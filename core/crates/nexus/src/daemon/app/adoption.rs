//! Boot adoption and native transcript-forwarder ownership.

use super::*;

pub(super) struct SharedAppServerBootTarget {
    state_dir: String,
    harness_token: String,
    cwd: Option<String>,
    needs_spawn: bool,
    defer_spawn: bool,
}

impl AppState {
    /// Reattach daemon-owned loop/stream observers for active headed PTY runtimes after a daemon
    /// restart. This is adoption only: it does not relaunch a harness or mutate tmux state.
    pub async fn adopt_active_pty_runtimes(&self) {
        use nexus_store::repos::Sessions;
        if self.is_startup_revive_degraded() {
            return;
        }

        let stopped = nexus_store::repos::DaemonState::new(&self.store)
            .startup_revive_operator_stopped()
            .await
            .unwrap_or_default();
        self.revive_active_opencode_plugin_runtimes().await;
        self.adopt_active_codex_appserver_runtimes(&stopped).await;
        let runtimes = match AgentRuntimes::new(&self.store)
            .list_active_by_transport("pty")
            .await
        {
            Ok(rows) => rows,
            Err(error) => {
                tracing::warn!(
                    target: "nexus::revive",
                    error = %error,
                    "failed to list active PTY runtimes for daemon adoption"
                );
                return;
            }
        };
        for runtime in runtimes {
            if stopped.contains(&runtime.runtime_id, &runtime.agent_id) {
                continue;
            }
            let session = SessionId(runtime.runtime_id);
            let row = match Sessions::new(&self.store)
                .find_by_session_id(&session)
                .await
            {
                Ok(Some(row)) if row.is_agent() => row,
                Ok(_) => continue,
                Err(error) => {
                    tracing::warn!(
                        target: "nexus::revive",
                        session = %session,
                        error = %error,
                        "failed to load session row for active PTY adoption"
                    );
                    continue;
                }
            };
            let headed_runtime = headed_runtime_from_agent_token(Some(runtime.harness.as_str()));
            if let Some(supervisor) = &self.pty {
                // Only adopt an already-bound backend or an existing live exact-owner mux session.
                let mut adopted_manifest: Option<nexus_mux::MuxManifest> = None;
                if supervisor.transport().is_harness_alive(&session) != Some(true) {
                    match supervisor.probe_mux_owner(&session).await {
                        nexus_mux::MuxOwnerProbe::LiveVerified { manifest, .. } => {
                            adopted_manifest = Some(manifest);
                        }
                        nexus_mux::MuxOwnerProbe::LiveUnresponsive {
                            socket_path,
                            manifest,
                            peer_pid,
                            reason,
                        } => {
                            tracing::warn!(
                                target: "nexus::revive",
                                session = %session,
                                pid = manifest.pid,
                                child_pid = ?manifest.child_pid,
                                mux_host_exe = ?manifest.resolved_host_exe(),
                                scope_unit = ?manifest.scope_unit,
                                peer_pid = ?peer_pid,
                                socket_path = %socket_path,
                                reason = %reason,
                                "mux owner is alive but unresponsive; skipping PTY boot adoption"
                            );
                            continue;
                        }
                        nexus_mux::MuxOwnerProbe::LiveUnverified { .. } => continue,
                        nexus_mux::MuxOwnerProbe::NoOwner { stale_manifest } => {
                            if stale_manifest {
                                supervisor.remove_stale_mux_manifest(&session);
                            }
                            continue;
                        }
                    }
                }
                let cwd = row.cwd.clone().or(runtime.cwd.clone()).unwrap_or_else(|| {
                    default_agent_cwd_for(row.agent_id.as_deref(), &row.display_name())
                });
                if let Err(error) = supervisor
                    .adopt_pty_backend(&session, &cwd, headed_runtime)
                    .await
                {
                    tracing::warn!(
                        target: "nexus::revive",
                        session = %session,
                        name = %row.display_name(),
                        error = %error,
                        "failed to adopt active mux runtime; drain loop not started"
                    );
                    continue;
                }
                if let Err(error) = supervisor.stamp_bound_process_ledger(&session).await {
                    tracing::warn!(
                        target: "nexus::revive",
                        session = %session,
                        name = %row.display_name(),
                        error = %error,
                        "failed to stamp os_pid process ledger after PTY boot adoption"
                    );
                }
                if let Some(stored_key) = row.client_key.as_deref() {
                    let verified_root = runtime
                        .os_pid
                        .and_then(|p| u32::try_from(p).ok())
                        .filter(|p| *p > 0)
                        .and_then(|pid| {
                            let id = nexus_common::process_ids::process_identity_for_pid(pid)?;
                            if let Some(manifest) = adopted_manifest.as_ref() {
                                let m_pid = manifest.pid;
                                if m_pid > 0 && m_pid != pid {
                                    // Prefer the verified manifest host pid if os_pid drifted.
                                    let mid = nexus_common::process_ids::process_identity_for_pid(m_pid)?;
                                    return Some((m_pid, mid.start_time_ticks));
                                }
                            }
                            Some((pid, id.start_time_ticks))
                        })
                        .or_else(|| {
                            adopted_manifest.as_ref().and_then(|m| {
                                let id = nexus_common::process_ids::process_identity_for_pid(m.pid)?;
                                Some((m.pid, id.start_time_ticks))
                            })
                        });
                    if let Some((root_pid, root_start_ticks)) = verified_root {
                        self.session_key_proofs.record_root_process(
                            &session.0,
                            root_pid,
                            root_start_ticks,
                        );
                        let adopted_key = self
                            .session_key_proofs
                            .adopt_session_key_if_present(
                                std::path::Path::new(&self.nexus_home),
                                &session.0,
                                stored_key,
                            )
                            .is_some();
                        if !adopted_key {
                            if let Err(error) = self
                                .session_key_proofs
                                .mint_session_key_from_stored_handle(
                                    std::path::Path::new(&self.nexus_home),
                                    &session.0,
                                    stored_key,
                                )
                            {
                                tracing::warn!(
                                    target: "nexus::auth",
                                    session = %session,
                                    %error,
                                    "failed to re-mint missing ephemeral session key during PTY boot adoption"
                                );
                            }
                        }
                        let adopted_agent_id = row
                            .agent_id
                            .as_deref()
                            .unwrap_or(session.0.as_str());
                        // Never hash a stored `sha256:<hex>` handle as if it were a plaintext client key.
                        let mint_client_key = if stored_key.starts_with("sha256:") {
                            ""
                        } else {
                            stored_key
                        };
                        let _ = self
                            .ensure_signed_session_mint(
                                &session.0,
                                adopted_agent_id,
                                runtime.harness.as_str(),
                                mint_client_key,
                                Some(nexus_store::repos::MintReason::Restart),
                            )
                            .await;
                        tracing::debug!(
                            target: "nexus::auth",
                            session = %session,
                            root_pid,
                            adopted_key,
                            "verified live root, ephemeral session key, and signed mint during PTY boot adoption"
                        );
                    } else {
                        tracing::warn!(
                            target: "nexus::auth",
                            session = %session,
                            "skipped credential re-signing on PTY adoption: could not verify live root pid"
                        );
                    }
                }
                if let Some(manifest) = adopted_manifest.as_ref() {
                    tracing::info!(
                        target: "nexus::revive",
                        session_id = %session,
                        agent = %row.display_name(),
                        harness = %runtime.harness,
                        mux_host_pid = manifest.pid,
                        child_pid = ?manifest.child_pid,
                        mux_host_exe = ?manifest.resolved_host_exe(),
                        mux_host_version = ?manifest.host_version,
                        "adopted live mux-host PTY runtime and stamped process ledger"
                    );
                }
                if let Some(
                    health @ (nexus_contracts::InputHealth::Dead
                    | nexus_contracts::InputHealth::Unresponsive(_)),
                ) = supervisor.transport().check_harness_input_health(&session)
                {
                    tracing::warn!(
                        target: "nexus::revive",
                        session = %session,
                        name = %row.display_name(),
                        health = ?health,
                        "adopted mux runtime failed input-health verification; tearing down for startup revive"
                    );
                    supervisor.kill_and_wait(&session).await;
                    continue;
                }
                let adopted_agent_id = row
                    .agent_id
                    .as_deref()
                    .unwrap_or(session.0.as_str());
                if !self
                    .adopted_headed_proxy_route_is_live(
                        runtime.harness.as_str(),
                        adopted_agent_id,
                        &session,
                    )
                    .await
                {
                    tracing::warn!(
                        target: "nexus::revive",
                        session = %session,
                        name = %row.display_name(),
                        harness = %runtime.harness,
                        "adopted mux runtime has dead or mismatched proxy route; tearing down for clean respawn"
                    );
                    supervisor.kill_and_wait(&session).await;
                    self.retire_dead_port_headed_mux(runtime.harness.as_str(), &session)
                        .await;
                    continue;
                }
                self.restore_adopted_headed_proxy_route(
                    supervisor,
                    runtime.harness.as_str(),
                    adopted_agent_id,
                    &session,
                )
                .await;
            }
            if let Err(error) = self
                .presence
                .mark_transport_present(&session, TransportHandle::EventLoop)
                .await
            {
                if let Some(supervisor) = &self.pty {
                    self.detach_headed_proxy_route(supervisor, runtime.harness.as_str(), &session);
                }
                tracing::warn!(
                    target: "nexus::presence",
                    session = %session,
                    error = %error,
                    "failed to materialize adopted PTY runtime presence"
                );
                // Earlier adoption/attachment work remains; only the later wakeable tail stops.
                continue;
            }
            self.upgrade_legacy_tmux_capsule_backend(&session).await;
            self.spawn_raw_stream_writer_for_terminal(&session).await;
            match headed_runtime {
                HeadedRuntimeKind::ClaudeNative => {
                    self.spawn_claude_native_forwarder_if_needed(&session).await;
                }
                HeadedRuntimeKind::AntigravityNative => {
                    self.spawn_antigravity_native_forwarder_if_needed(&session)
                        .await;
                }
                HeadedRuntimeKind::OpenCodePlugin => {
                    self.spawn_opencode_native_forwarder_if_needed(&session)
                        .await;
                }
                HeadedRuntimeKind::HermesGateway => {
                    self.spawn_hermes_native_forwarder_if_needed(&session).await;
                }
                HeadedRuntimeKind::CodexAppServer => {}
                HeadedRuntimeKind::Screen => {
                    self.spawn_generic_pty_reader_if_needed(&session, runtime.harness.as_str())
                        .await;
                }
            }
            self.reconcile_adopted_turn_presence(&session).await;
            if let Some(w) = &self.loop_wiring {
                w.spawn_loop(&session, &row.project).await;
                w.ring(&session);
            }
            self.kick_setup_monitor();
        }
    }

    /// Reconcile adopted runtime presence from the authoritative native turn state so a turn
    /// that finished while the daemon was away clears stale pre-restart `busy`, and a turn still
    /// running after adoption stays `busy`.
    pub(crate) async fn reconcile_adopted_turn_presence(&self, session: &SessionId) {
        match self.agent.observe_turn(session).state {
            nexus_contracts::TurnState::VerifiedIdle => {
                self.ws
                    .confirm_foreground_turn_idle(session, Some("adopted_idle"))
                    .await;
            }
            nexus_contracts::TurnState::NativeOpen => {
                let _ = self
                    .ws
                    .sync_activity_presence(&self.store, session, nexus_contracts::Presence::Busy)
                    .await;
            }
            nexus_contracts::TurnState::Unknown | nexus_contracts::TurnState::Unavailable => {}
        }
    }

    async fn restore_adopted_headed_proxy_route(
        &self,
        supervisor: &PtySupervisor,
        harness: &str,
        agent_id: &str,
        session: &SessionId,
    ) -> bool {
        let home = self.nexus_home();
        let agent_proxy_enabled = self.agent_proxy_enabled(agent_id).await;
        match harness {
            "claude"
                if crate::daemon::proxy_control::claude_route::has_persisted_claude_proxy_route(
                    home,
                    &session.0,
                ) =>
            {
                match crate::daemon::proxy_control::policy::try_prepare_route_for_agent(
                    "claude",
                    agent_id,
                    &session.0,
                    agent_proxy_enabled,
                    || {
                        crate::daemon::proxy_control::claude_route::restore_proxy_route(
                            self,
                            agent_id,
                            &session.0,
                            &session.0,
                        )
                    },
                )
                .await
                {
                    Ok(Some(route)) => {
                        supervisor.attach_claude_proxy_route(session.clone(), route);
                        true
                    }
                    Ok(None) => false,
                    Err(error) => {
                        tracing::warn!(
                            target: "nexus::proxy",
                            session = %session,
                            harness = "claude",
                            error = %error.message,
                            "failed to restore Claude proxy route during boot adoption"
                        );
                        false
                    }
                }
            }
            "agy"
                if crate::daemon::proxy_control::agy_route::has_persisted_agy_proxy_route(
                    home,
                    &session.0,
                ) =>
            {
                match crate::daemon::proxy_control::policy::try_prepare_route_for_agent(
                    "agy",
                    agent_id,
                    &session.0,
                    agent_proxy_enabled,
                    || {
                        crate::daemon::proxy_control::agy_route::restore_agy_proxy_route(
                            self,
                            agent_id,
                            &session.0,
                            &session.0,
                        )
                    },
                )
                .await
                {
                    Ok(Some(route)) => {
                        supervisor.attach_agy_proxy_route(session.clone(), route);
                        true
                    }
                    Ok(None) => false,
                    Err(error) => {
                        tracing::warn!(
                            target: "nexus::proxy",
                            session = %session,
                            harness = "agy",
                            error = %error.message,
                            "failed to restore Antigravity proxy route during boot adoption"
                        );
                        false
                    }
                }
            }
            "codex"
                if crate::daemon::proxy_control::codex_route::has_persisted_codex_proxy_route(
                    home,
                    &session.0,
                ) =>
            {
                match crate::daemon::proxy_control::policy::try_prepare_route_for_agent(
                    "codex",
                    agent_id,
                    &session.0,
                    agent_proxy_enabled,
                    || {
                        crate::daemon::proxy_control::codex_route::restore_codex_proxy_route(
                            self,
                            agent_id,
                            &session.0,
                            &session.0,
                        )
                    },
                )
                .await
                {
                    Ok(Some(route)) => {
                        supervisor.attach_codex_proxy_route(session.clone(), route);
                        true
                    }
                    Ok(None) => false,
                    Err(error) => {
                        tracing::warn!(
                            target: "nexus::proxy",
                            session = %session,
                            harness = "codex",
                            error = %error.message,
                            "failed to restore Codex proxy route during boot adoption"
                        );
                        false
                    }
                }
            }
            "hermes"
                if crate::daemon::proxy_control::hermes_route::has_persisted_hermes_proxy_route(
                    home,
                    &session.0,
                ) =>
            {
                match crate::daemon::proxy_control::policy::try_prepare_route_for_agent(
                    "hermes",
                    agent_id,
                    &session.0,
                    agent_proxy_enabled,
                    || {
                        crate::daemon::proxy_control::hermes_route::restore_hermes_proxy_route(
                            self,
                            agent_id,
                            &session.0,
                            &session.0,
                        )
                    },
                )
                .await
                {
                    Ok(Some(route)) => {
                        supervisor.attach_hermes_proxy_route(session.clone(), route);
                        true
                    }
                    Ok(None) => false,
                    Err(error) => {
                        tracing::warn!(
                            target: "nexus::proxy",
                            session = %session,
                            harness = "hermes",
                            error = %error.message,
                            "failed to restore Hermes proxy route during boot adoption"
                        );
                        false
                    }
                }
            }
            "pi"
                if crate::daemon::proxy_control::pi_route::has_persisted_pi_proxy_route(
                    home,
                    &session.0,
                ) =>
            {
                match crate::daemon::proxy_control::policy::try_prepare_route_for_agent(
                    "pi",
                    agent_id,
                    &session.0,
                    agent_proxy_enabled,
                    || {
                        crate::daemon::proxy_control::pi_route::restore_pi_proxy_route(
                            self,
                            agent_id,
                            &session.0,
                            &session.0,
                        )
                    },
                )
                .await
                {
                    Ok(Some(route)) => {
                        supervisor.attach_pi_proxy_route(session.clone(), route);
                        true
                    }
                    Ok(None) => false,
                    Err(error) => {
                        tracing::warn!(
                            target: "nexus::proxy",
                            session = %session,
                            harness = "pi",
                            error = %error.message,
                            "failed to restore Pi proxy route during boot adoption"
                        );
                        false
                    }
                }
            }
            _ => false,
        }
    }

    fn detach_headed_proxy_route(
        &self,
        supervisor: &PtySupervisor,
        harness: &str,
        session: &SessionId,
    ) {
        match harness {
            "claude" => {
                let _ = supervisor.detach_claude_proxy_route(session);
            }
            "agy" => {
                let _ = supervisor.detach_agy_proxy_route(session);
            }
            "codex" => {
                let _ = supervisor.detach_codex_proxy_route(session);
            }
            "hermes" => {
                let _ = supervisor.detach_hermes_proxy_route(session);
            }
            "pi" => {
                let _ = supervisor.detach_pi_proxy_route(session);
            }
            _ => {}
        }
    }

    async fn adopt_active_codex_appserver_runtimes(
        &self,
        stopped: &nexus_store::repos::StartupReviveOperatorStopped,
    ) {
        self.adopt_active_codex_appserver_runtimes_inner(stopped, None)
            .await;
    }

    #[cfg(feature = "test-support")]
    #[doc(hidden)]
    pub async fn adopt_active_codex_appserver_runtimes_paused_for_test(
        &self,
        entered_tx: tokio::sync::oneshot::Sender<()>,
        release_rx: tokio::sync::oneshot::Receiver<()>,
    ) {
        let stopped = nexus_store::repos::DaemonState::new(&self.store)
            .startup_revive_operator_stopped()
            .await
            .unwrap_or_default();
        self.adopt_active_codex_appserver_runtimes_inner(&stopped, Some((entered_tx, release_rx)))
            .await;
    }

    #[cfg(feature = "test-support")]
    #[doc(hidden)]
    pub async fn hold_revive_spawn_and_arm_cancel_for_test(
        &self,
        agent_id: Option<&str>,
        session: &SessionId,
        entered_tx: tokio::sync::oneshot::Sender<()>,
        release_rx: tokio::sync::oneshot::Receiver<()>,
    ) -> bool {
        let key = crate::daemon::runtime_revive_gate::LifecycleKey::for_runtime(agent_id, session);
        let Some(_spawn) = self
            .runtime_revive_gate
            .acquire_spawn(&key, &self.startup_revive.shutdown)
            .await
        else {
            return true;
        };
        let lease = self.runtime_revive_gate.acquire_key(&key).await;
        let cancel = lease.arm_attempt_cancel();
        drop(lease);
        let _ = entered_tx.send(());
        let _ = release_rx.await;
        cancel.is_cancelled()
    }

    #[cfg(feature = "test-support")]
    #[doc(hidden)]
    pub async fn arm_attempt_cancel_holding_lease_for_test(
        &self,
        agent_id: Option<&str>,
        session: &SessionId,
        acquired_tx: tokio::sync::oneshot::Sender<()>,
        release_rx: tokio::sync::oneshot::Receiver<()>,
    ) {
        let key = crate::daemon::runtime_revive_gate::LifecycleKey::for_runtime(agent_id, session);
        let lease = self.runtime_revive_gate.acquire_key(&key).await;
        let _ = acquired_tx.send(());
        let _ = release_rx.await;
        let _ = lease.arm_attempt_cancel();
        drop(lease);
    }

    async fn adopt_active_codex_appserver_runtimes_inner(
        &self,
        stopped: &nexus_store::repos::StartupReviveOperatorStopped,
        mut before_publish_pause: Option<(
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>,
    ) {
        use nexus_store::repos::Sessions;
        let Some(supervisor) = &self.pty else {
            return;
        };
        let Some(events) = self.loop_wiring.as_ref().map(|w| w.events.clone()) else {
            return;
        };
        let runtimes = match AgentRuntimes::new(&self.store)
            .list_active_by_transport("codex-appserver")
            .await
        {
            Ok(rows) => rows,
            Err(error) => {
                tracing::warn!(
                    target: "nexus::revive",
                    error = %error,
                    "failed to list active codex-appserver runtimes for daemon adoption"
                );
                return;
            }
        };
        let exe = std::env::current_exe()
            .ok()
            .and_then(|p| p.to_str().map(String::from))
            .unwrap_or_else(|| "nexus".into());
        for runtime in runtimes {
            if self.startup_revive.shutdown.is_cancelled()
                || self.presence.is_background_offline_fenced()
            {
                break;
            }
            if stopped.contains(&runtime.runtime_id, &runtime.agent_id) {
                continue;
            }
            let session = SessionId(runtime.runtime_id);
            let row = match Sessions::new(&self.store)
                .find_by_session_id(&session)
                .await
            {
                Ok(Some(row)) if row.is_agent() => row,
                Ok(_) => continue,
                Err(error) => {
                    tracing::warn!(
                        target: "nexus::revive",
                        session = %session,
                        error = %error,
                        "failed to load session row for active codex-appserver adoption"
                    );
                    continue;
                }
            };

            let key = crate::daemon::runtime_revive_gate::LifecycleKey::for_runtime(
                row.agent_id.as_deref(),
                &session,
            );
            let Some(_spawn) = self
                .runtime_revive_gate
                .acquire_spawn(&key, &self.startup_revive.shutdown)
                .await
            else {
                break;
            };
            let lease = self.acquire_revive_gate(&row).await;
            if self.startup_revive.shutdown.is_cancelled()
                || self.presence.is_background_offline_fenced()
            {
                break;
            }
            let aid = row
                .agent_id
                .as_deref()
                .unwrap_or(runtime.agent_id.as_str());
            if self.is_stopped_checked(&session.0, aid).await.unwrap_or(true)
                || self
                    .is_runtime_replaced(aid, &session.0)
                    .await
                    .unwrap_or(true)
                || !self.is_agent_revive_eligible(aid).await.unwrap_or(false)
            {
                continue;
            }
            let tr = supervisor.codex_transport();
            if tr.is_bound(&session) && tr.owned_process_alive(&session) != Some(false) {
                continue;
            }
            let revocation_epoch = lease.revocation_epoch();

            match supervisor.probe_mux_owner(&session).await {
                nexus_mux::MuxOwnerProbe::LiveVerified { .. } => {}
                nexus_mux::MuxOwnerProbe::LiveUnresponsive {
                    socket_path,
                    manifest,
                    peer_pid,
                    reason,
                } => {
                    tracing::warn!(
                        target: "nexus::revive",
                        session = %session,
                        pid = manifest.pid,
                        child_pid = ?manifest.child_pid,
                        scope_unit = ?manifest.scope_unit,
                        peer_pid = ?peer_pid,
                        socket_path = %socket_path,
                        reason = %reason,
                        "mux owner is alive but unresponsive; skipping Codex boot adoption"
                    );
                    continue;
                }
                nexus_mux::MuxOwnerProbe::LiveUnverified { .. } => continue,
                nexus_mux::MuxOwnerProbe::NoOwner { stale_manifest } => {
                    if stale_manifest {
                        supervisor.remove_stale_mux_manifest(&session);
                    }
                    continue;
                }
            }
            let Ok((codex_sock, recorded_pid)) = self.codex_upstream_socket_and_pid(&session).await
            else {
                continue;
            };
            let (probe_state, live_peer_pid) =
                nexus_harness_codex::CodexAppServer::probe_socket_state_with_peer_pid(&codex_sock)
                    .await;
            if probe_state != nexus_harness_codex::SocketProbeState::Live {
                // Upstream app-server is absent or unreachable; never mark Ready/online here.
                // Let startup_revive / ReviveRoute::CodexAppServer surface or recover it cleanly.
                continue;
            }
            if nexus_harness_codex::is_shared_app_server_socket(&codex_sock)
                && matches!(
                    (recorded_pid, live_peer_pid),
                    (Some(old_pid), Some(new_pid)) if old_pid != new_pid
                )
            {
                // Viewer belongs to a dead previous shared app-server generation; skip dual
                // adoption so startup_revive recycles the stale v2 viewer onto the live server.
                continue;
            }
            let Ok((mut sdir, tid, homes, fb)) = self.resolve_codex_revive_seed(&row, None).await
            else {
                continue;
            };
            if let Some(derived_sdir) =
                revive_headed::derive_codex_state_dir_from_socket(&codex_sock, &session)
            {
                sdir = derived_sdir.to_string_lossy().into_owned();
            }
            let adopt_server_dir = codex_sock.parent().map(std::path::Path::to_path_buf);
            let Ok((rep, obs)) = self
                .commit_native_obs(&row, Self::codex_revive_model_profile())
                .await
            else {
                continue;
            };
            let name = row.name.clone().unwrap_or_else(|| session.0.clone());
            let cwd = row
                .cwd
                .clone()
                .or(runtime.cwd.clone())
                .unwrap_or_else(|| default_agent_cwd_for(row.agent_id.as_deref(), &name));
            let kind = harness_from_token(row.agent.as_deref());
            let meta = revive_headed::PlanMeta::new(row.clone(), kind, cwd, fb);
            #[cfg(target_os = "linux")]
            let meta = {
                let mut meta = meta;
                if !nexus_harness_codex::is_shared_app_server_socket(&codex_sock) {
                    let Ok(Some(pin)) = self.codex_survivor(&session, &codex_sock).await else {
                        continue;
                    };
                    meta.codex_generation = Some(pin);
                }
                meta
            };
            let size = portable_pty::PtySize {
                rows: nexus_pty::DEFAULT_UNATTACHED_PTY_ROWS,
                cols: nexus_pty::DEFAULT_UNATTACHED_PTY_COLS,
                pixel_width: 0,
                pixel_height: 0,
            };
            let base_timeout =
                std::time::Duration::from_millis(self.startup_revive.attempt_timeout_ms);
            let cancel = lease.arm_attempt_cancel();
            drop(lease);

            let needs_route = crate::daemon::proxy_control::codex_route::has_persisted_codex_proxy_route(
                self.nexus_home(), &session.0,
            );
            if !self
                .adopted_headed_proxy_route_is_live("codex", meta.agent_id(), &session)
                .await
            {
                tracing::warn!(
                    target: "nexus::revive",
                    session = %session,
                    name = %row.display_name(),
                    "active Codex server has a dead or mismatched proxy route; holding adoption"
                );
                if nexus_harness_codex::is_shared_app_server_socket(&codex_sock) {
                    self.retire_dead_port_headed_mux("codex", &session).await;
                }
                continue;
            }

            let codex_proxy_attached = self
                .restore_adopted_headed_proxy_route(
                    &supervisor,
                    "codex",
                    meta.agent_id(),
                    &session,
                )
                .await;

            if needs_route && !codex_proxy_attached {
                tracing::warn!(target: "nexus::revive", session = %session,
                    "Codex proxy restoration failed; holding server adoption");
                continue;
            }

            let open_res = tokio::select! {
                biased;
                _ = self.startup_revive.shutdown.cancelled() => {
                    if codex_proxy_attached {
                        let _ = supervisor.detach_codex_proxy_route(&session);
                    }
                    break;
                }
                _ = cancel.cancelled() => {
                    if codex_proxy_attached {
                        let _ = supervisor.detach_codex_proxy_route(&session);
                    }
                    continue;
                }
                res = supervisor.spawn_unpublished_codex_appserver(
                    meta.target(&rep, size),
                    &exe,
                    events.clone(),
                    &sdir,
                    tid,
                    homes,
                    Some(self.codex_thread_persistence_callback()),
                    Some(obs.reporting()),
                    base_timeout,
                    true,
                    adopt_server_dir.as_deref(),
                ) => res,
            };
            let u = match open_res {
                Ok(u) => u,
                Err(error) => {
                    if codex_proxy_attached {
                        let _ = supervisor.detach_codex_proxy_route(&session);
                    }
                    tracing::warn!(
                        target: "nexus::revive",
                        session = %session,
                        name = %row.display_name(),
                        error = %error,
                        "failed to adopt active codex-appserver runtime during boot"
                    );
                    continue;
                }
            };
            let unpublished = revive_headed::UnpublishedRuntime::CodexAppServer(meta, u, obs);
            if let Some((entered_tx, release_rx)) = before_publish_pause.take() {
                let _ = entered_tx.send(());
                let _ = release_rx.await;
            }
            if cancel.is_cancelled()
                || self.startup_revive.shutdown.is_cancelled()
                || self.presence.is_background_offline_fenced()
            {
                if codex_proxy_attached {
                    let _ = supervisor.detach_codex_proxy_route(&session);
                }
                unpublished.dispose_loser().await;
                if self.startup_revive.shutdown.is_cancelled() {
                    break;
                }
                continue;
            }

            let lease = self.acquire_revive_gate(&row).await;
            if cancel.is_cancelled()
                || self.startup_revive.shutdown.is_cancelled()
                || self.presence.is_background_offline_fenced()
            {
                drop(lease);
                if codex_proxy_attached {
                    let _ = supervisor.detach_codex_proxy_route(&session);
                }
                unpublished.dispose_loser().await;
                if self.startup_revive.shutdown.is_cancelled() {
                    break;
                }
                continue;
            }
            match Box::pin(self.bind_published_runtime_locked(
                &lease,
                unpublished,
                revive_headed::PublicationFence::OrdinaryEnsure {
                    revocation_epoch,
                    authority: revive_headed::EnsureAuthority::AutomaticWake,
                },
            ))
            .await
            {
                Ok(_) => {}
                Err(revive_headed::BindFailure::Loser(loser, loss)) => {
                    drop(lease);
                    if codex_proxy_attached {
                        let _ = supervisor.detach_codex_proxy_route(&session);
                    }
                    loser.dispose_loser().await;
                    tracing::debug!(
                        target: "nexus::revive",
                        session = %session,
                        name = %row.display_name(),
                        already_live = matches!(loss, revive_headed::BindLoss::AlreadyLive),
                        "boot codex-appserver adoption lost publication fence"
                    );
                }
                Err(revive_headed::BindFailure::Error(loser, error)) => {
                    drop(lease);
                    if codex_proxy_attached {
                        let _ = supervisor.detach_codex_proxy_route(&session);
                    }
                    if let Some(loser) = loser {
                        loser.dispose_loser().await;
                    }
                    tracing::warn!(
                        target: "nexus::revive",
                        session = %session,
                        name = %row.display_name(),
                        error = ?error,
                        "failed to publish adopted codex-appserver runtime"
                    );
                }
            }
        }
    }

    /// Read-only check: returns `true` iff this app-server runtime has BOTH a `LiveVerified`
    /// `mux-host` viewer AND a matching `Live` upstream app-server socket (not a replaced shared
    /// server from a previous PID). Never spawns or mutates state.
    pub(super) async fn is_surviving_app_server_adoptable(&self, row: &SessionRow) -> bool {
        if revive_route(row.transport.as_deref()) != ReviveRoute::CodexAppServer {
            return false;
        }
        let Some(sup) = &self.pty else {
            return false;
        };
        if !matches!(
            sup.probe_mux_owner(&row.session_id).await,
            nexus_mux::MuxOwnerProbe::LiveVerified { .. }
        ) {
            return false;
        }
        let Ok((upstream_sock, recorded_pid)) =
            self.codex_upstream_socket_and_pid(&row.session_id).await
        else {
            return false;
        };
        let (probe_state, live_peer_pid) =
            nexus_harness_codex::CodexAppServer::probe_socket_state_with_peer_pid(&upstream_sock)
                .await;
        if probe_state != nexus_harness_codex::SocketProbeState::Live {
            return false;
        }
        let shared_replaced = nexus_harness_codex::is_shared_app_server_socket(&upstream_sock)
            && matches!(
                (recorded_pid, live_peer_pid),
                (Some(old_pid), Some(new_pid)) if old_pid != new_pid
            );
        !shared_replaced
    }

    /// Fast read-only collection of shared app-server directories that actually need boot-time
    /// adoption or pre-start. Skips legacy per-session sockets and unresponsive/unverified viewers
    /// without probing upstream app-server sockets, so `schedule_supervision_workers` can spawn
    /// per-agent workers immediately whenever no shared-server boot preparation is needed.
    pub(super) async fn collect_shared_app_server_boot_targets(
        &self,
        candidates: &[nexus_store::repos::StartupReviveCandidate],
    ) -> Vec<SharedAppServerBootTarget> {
        use nexus_store::repos::{
            HarnessDesiredState, Sessions, StartupReviveCandidateState as CState,
        };
        use std::collections::BTreeMap;

        let Some(sup) = &self.pty else {
            return Vec::new();
        };
        // Keyed by canonical shared server directory.
        let mut targets: BTreeMap<std::path::PathBuf, SharedAppServerBootTarget> = BTreeMap::new();

        for c in candidates {
            if self.is_startup_revive_degraded()
                || self.startup_revive.shutdown.is_cancelled()
                || self.presence.is_background_offline_fenced()
            {
                return Vec::new();
            }
            if !matches!(c.state, CState::Pending | CState::Failed)
                || revive_route(Some(c.transport.as_str())) != ReviveRoute::CodexAppServer
            {
                continue;
            }
            if c.supervision
                .as_ref()
                .is_some_and(|s| s.desired != HarnessDesiredState::Running)
            {
                continue;
            }
            if !self
                .is_agent_revive_eligible(&c.agent_id)
                .await
                .unwrap_or(false)
                || self
                    .is_stopped_checked(&c.runtime_id, &c.agent_id)
                    .await
                    .unwrap_or(true)
                || self
                    .is_runtime_replaced(&c.agent_id, &c.runtime_id)
                    .await
                    .unwrap_or(true)
            {
                continue;
            }
            let sid = SessionId(c.runtime_id.clone());
            let Ok(Some(row)) = Sessions::new(&self.store).find_by_session_id(&sid).await else {
                continue;
            };
            if self.is_runtime_alive_for_revive(&row) {
                continue;
            }
            let Ok((sdir, _tid, homes, _fb)) = self.resolve_codex_revive_seed(&row, None).await
            else {
                continue;
            };
            let (needs_spawn, mut defer_spawn) = match sup.probe_mux_owner(&row.session_id).await {
                nexus_mux::MuxOwnerProbe::NoOwner { .. } => (true, false),
                nexus_mux::MuxOwnerProbe::LiveVerified { .. } => {
                    let Ok((sock, recorded_pid)) =
                        self.codex_upstream_socket_and_pid(&row.session_id).await
                    else {
                        continue;
                    };
                    if !nexus_harness_codex::is_shared_app_server_socket(&sock) {
                        continue;
                    }
                    (false, recorded_pid.is_none())
                }
                nexus_mux::MuxOwnerProbe::LiveUnverified { .. }
                | nexus_mux::MuxOwnerProbe::LiveUnresponsive { .. } => continue,
            };
            let shared_dir = nexus_harness_codex::CodexAppServer::shared_dir_for_state_dir(
                std::path::Path::new(&sdir),
            );
            // Match `prepare_codex_opts`: the shared app-server always uses the machine
            // `CODEX_HOME`, while legacy `<state_dir>/codex-sessions/<sid>/codex-home`
            // rollouts migrate on per-agent resume. If any candidate carries an explicit
            // non-legacy `codex_home` that disagrees with the machine `CODEX_HOME`, defer
            // pre-start so boot never locks the shared server onto a conflicting auth boundary.
            let machine_home =
                nexus_harness_codex::app_server::resolve_machine_codex_home_from_env(&shared_dir)
                    .ok();
            let has_conflicting_explicit_home = homes.iter().any(|home| {
                !nexus_harness_codex::app_server::nexus_managed_codex_home(home)
                    && !machine_home.as_deref().is_some_and(|machine| {
                        nexus_harness_codex::app_server::codex_homes_match(home, machine)
                    })
            });
            if has_conflicting_explicit_home {
                defer_spawn = true;
            }
            let key = nexus_harness_codex::app_server::canonicalize_codex_home_path(&shared_dir);
            let entry = targets
                .entry(key)
                .or_insert_with(|| SharedAppServerBootTarget {
                    state_dir: sdir,
                    harness_token: row.agent.clone().unwrap_or_else(|| c.harness.clone()),
                    cwd: row.cwd.clone(),
                    needs_spawn: false,
                    defer_spawn: false,
                });
            entry.needs_spawn |= needs_spawn;
            entry.defer_spawn |= defer_spawn;
        }

        targets.into_values().collect()
    }

    /// Adopt an existing shared app-server or start ONE before startup-revive resumes individual
    /// app-server agents. Runs outside per-agent `revive_attempt_timeout`, is a strict no-op when
    /// `targets` is empty, and respects MCP Hub token isolation and legacy unrecorded stale-viewer
    /// safety.
    pub(super) async fn prepare_shared_app_server_targets(
        &self,
        targets: Vec<SharedAppServerBootTarget>,
    ) {
        if targets.is_empty()
            || self.startup_revive.shutdown.is_cancelled()
            || self.presence.is_background_offline_fenced()
        {
            return;
        }
        let Some(sup) = &self.pty else {
            return;
        };
        let hub_live = tokio::select! {
            biased;
            _ = self.startup_revive.shutdown.cancelled() => return,
            live = crate::daemon::mcp_hub_client::is_live_hub_reachable_for_cutover(
                std::path::Path::new(&self.nexus_home),
            ) => live,
        };
        let exe = std::env::current_exe()
            .ok()
            .and_then(|p| p.to_str().map(String::from))
            .unwrap_or_else(|| "nexus".into());

        for target in targets {
            if self.startup_revive.shutdown.is_cancelled()
                || self.presence.is_background_offline_fenced()
            {
                break;
            }
            let adopt_only = hub_live || target.defer_spawn || !target.needs_spawn;
            let res = tokio::select! {
                biased;
                _ = self.startup_revive.shutdown.cancelled() => break,
                r = sup.ensure_shared_app_server_ready(
                    &exe,
                    &target.harness_token,
                    &target.state_dir,
                    target.cwd.as_deref(),
                    adopt_only,
                ) => r,
            };
            match res {
                Ok(Some(ready)) => {
                    tracing::info!(
                        target: "nexus::revive",
                        socket = %ready.socket.display(),
                        adopted_existing = ready.adopted_existing,
                        pid = ?ready.pid,
                        "shared app-server ready before startup_revive resumes agents"
                    );
                }
                Ok(None) => {}
                Err(error) => {
                    tracing::warn!(
                        target: "nexus::revive",
                        state_dir = %target.state_dir,
                        adopt_only,
                        error = %error,
                        "shared app-server boot preparation failed; falling through to per-agent revive"
                    );
                }
            }
        }
    }

    /// Dual-adopt a live surviving app-server + `mux-host` viewer BEFORE waiting out a retry
    /// backoff or enforcing `max_attempts`. Never cold-spawns and never resets launch budgets.
    pub(super) async fn adopt_surviving_app_server_before_retry(
        &self,
        epoch: &str,
        rid: &str,
        aid: &str,
    ) -> bool {
        use nexus_store::repos::{
            HarnessDesiredState, Sessions, StartupReviveCandidateState as CState,
        };

        if self.is_startup_revive_degraded()
            || self.startup_revive.shutdown.is_cancelled()
            || self.presence.is_background_offline_fenced()
        {
            return false;
        }
        let max_att = self.startup_revive.max_attempts.max(1);
        let Some(_cand) = self.load_cand(epoch, rid).await.filter(|c| {
            c.agent_id == aid
                && matches!(c.state, CState::Pending | CState::Failed)
                && !c
                    .supervision
                    .as_ref()
                    .is_some_and(|s| s.desired != HarnessDesiredState::Running)
                && (c.state == CState::Failed
                    || c.attempts >= max_att
                    || c.supervision.as_ref().is_some_and(|s| {
                        matches!(
                            s.report.state,
                            nexus_contracts::RuntimeSupervisionState::Backoff
                                | nexus_contracts::RuntimeSupervisionState::Capped
                        ) || s.report.next_retry_at_ms.is_some()
                    }))
        }) else {
            return false;
        };
        let sid = SessionId(rid.to_string());
        let Ok(Some(row)) = Sessions::new(&self.store).find_by_session_id(&sid).await else {
            return false;
        };
        if row.agent_id.as_deref() != Some(aid)
            || !row.is_agent()
            || revive_route(row.transport.as_deref()) != ReviveRoute::CodexAppServer
            || self.is_runtime_alive_for_revive(&row)
            || !self.is_surviving_app_server_adoptable(&row).await
        {
            return false;
        }

        let key = crate::daemon::runtime_revive_gate::LifecycleKey::for_runtime(
            (!aid.is_empty()).then_some(aid),
            &sid,
        );
        let Some(_spawn) = self
            .runtime_revive_gate
            .acquire_spawn(&key, &self.startup_revive.shutdown)
            .await
        else {
            return false;
        };
        let _permit = tokio::select! {
            biased;
            _ = self.startup_revive.shutdown.cancelled() => return false,
            permit = self.startup_revive.concurrency.clone().acquire_owned() => match permit {
                Ok(permit) => permit,
                Err(_) => return false,
            },
        };
        let Some(lease) = self.lock_cand(aid, rid).await else {
            return false;
        };
        if self.startup_revive.shutdown.is_cancelled()
            || self.presence.is_background_offline_fenced()
            || !self.is_agent_revive_eligible(aid).await.unwrap_or(false)
            || self.is_stopped_checked(rid, aid).await.unwrap_or(true)
            || self.is_runtime_replaced(aid, rid).await.unwrap_or(true)
        {
            return false;
        }
        let Some(fresh_cand) = self.load_cand(epoch, rid).await.filter(|c| {
            c.agent_id == aid
                && matches!(c.state, CState::Pending | CState::Failed)
                && !c
                    .supervision
                    .as_ref()
                    .is_some_and(|s| s.desired != HarnessDesiredState::Running)
        }) else {
            return false;
        };
        let generation = fresh_cand.supervision.as_ref().map(|s| s.generation);
        let expected_state = fresh_cand.state;
        let expected_attempts = fresh_cand.attempts;
        if self.is_runtime_alive_for_revive(&row) {
            self.mark_surviving_adopted_locked(
                &lease,
                epoch,
                rid,
                aid,
                expected_state,
                expected_attempts,
                generation,
            )
            .await;
            return true;
        }
        let revocation_epoch = lease.revocation_epoch();
        let plan = match self
            .build_revive_plan_locked_with_key(&lease, &row, None)
            .await
        {
            Ok(revive_headed::RevivePlan::AlreadyLive) => {
                self.mark_surviving_adopted_locked(
                    &lease,
                    epoch,
                    rid,
                    aid,
                    expected_state,
                    expected_attempts,
                    generation,
                )
                .await;
                return true;
            }
            Ok(plan @ revive_headed::RevivePlan::CodexAppServer(_, _, _, _, _, _, true, _, _)) => {
                plan
            }
            _ => return false,
        };
        let to = self.revive_attempt_timeout_for_plan(&plan);
        let cancel = lease.arm_attempt_cancel();
        drop(lease);

        let unpublished = match tokio::select! {
            biased;
            _ = self.startup_revive.shutdown.cancelled() => return false,
            _ = cancel.cancelled() => return false,
            r = tokio::time::timeout(to, self.spawn_unpublished_runtime(plan)) => r,
        } {
            Ok(Ok(Some(u))) => u,
            _ => return false,
        };

        if cancel.is_cancelled()
            || self.startup_revive.shutdown.is_cancelled()
            || self.presence.is_background_offline_fenced()
        {
            unpublished.dispose_loser().await;
            return false;
        }
        let Some(lease) = self.lock_cand(aid, rid).await else {
            unpublished.dispose_loser().await;
            return false;
        };
        if cancel.is_cancelled()
            || self.startup_revive.shutdown.is_cancelled()
            || self.presence.is_background_offline_fenced()
        {
            drop(lease);
            unpublished.dispose_loser().await;
            return false;
        }
        match Box::pin(self.bind_published_runtime_locked(
            &lease,
            unpublished,
            revive_headed::PublicationFence::OrdinaryEnsure {
                revocation_epoch,
                authority: revive_headed::EnsureAuthority::AutomaticWake,
            },
        ))
        .await
        {
            Ok(
                revive_headed::EnsureOutcome::Adopted | revive_headed::EnsureOutcome::AlreadyLive,
            ) => {
                self.mark_surviving_adopted_locked(
                    &lease,
                    epoch,
                    rid,
                    aid,
                    expected_state,
                    expected_attempts,
                    generation,
                )
                .await;
                true
            }
            Ok(revive_headed::EnsureOutcome::Respawned { .. }) => false,
            Err(revive_headed::BindFailure::Loser(loser, loss)) => {
                let adopted = matches!(loss, revive_headed::BindLoss::AlreadyLive);
                if adopted {
                    self.mark_surviving_adopted_locked(
                        &lease,
                        epoch,
                        rid,
                        aid,
                        expected_state,
                        expected_attempts,
                        generation,
                    )
                    .await;
                }
                drop(lease);
                loser.dispose_loser().await;
                adopted
            }
            Err(revive_headed::BindFailure::Error(loser, _)) => {
                drop(lease);
                if let Some(loser) = loser {
                    loser.dispose_loser().await;
                }
                false
            }
        }
    }

    pub(crate) async fn revive_active_opencode_plugin_runtimes(&self) {
        use nexus_store::repos::Sessions;
        let runtimes = match AgentRuntimes::new(&self.store)
            .list_active_by_transport("opencode-plugin")
            .await
        {
            Ok(rows) => rows,
            Err(error) => {
                tracing::warn!(
                    target: "nexus::revive",
                    error = %error,
                    "failed to list active OpenCode plugin runtimes for daemon revive"
                );
                return;
            }
        };
        let stopped = nexus_store::repos::DaemonState::new(&self.store)
            .startup_revive_operator_stopped()
            .await
            .unwrap_or_default();
        for runtime in runtimes {
            if stopped.contains(&runtime.runtime_id, &runtime.agent_id) {
                continue;
            }
            let session = SessionId(runtime.runtime_id);
            let row = match Sessions::new(&self.store)
                .find_by_session_id(&session)
                .await
            {
                Ok(Some(row)) if row.is_agent() => row,
                Ok(_) => continue,
                Err(error) => {
                    tracing::warn!(
                        target: "nexus::revive",
                        session = %session,
                        error = %error,
                        "failed to load session row for active OpenCode plugin revive"
                    );
                    continue;
                }
            };
            if let Some(name) = row.name.as_deref() {
                if let Err(error) = self.ensure_opencode_plugin_live(name, &row.project).await {
                    tracing::warn!(
                        target: "nexus::revive",
                        session = %row.session_id,
                        name = %row.display_name(),
                        error = ?error,
                        "failed to revive active OpenCode plugin runtime during daemon boot"
                    );
                }
            }
        }
    }

    /// Reattach daemon-owned stream observers for active headed Claude runtimes after a daemon
    /// restart. This is adoption only: it does not relaunch Claude or mutate tmux state.
    pub async fn adopt_active_claude_forwarders(&self) {
        let runtimes = match AgentRuntimes::new(&self.store)
            .list_active_by_harness_transport("claude", "pty")
            .await
        {
            Ok(rows) => rows,
            Err(error) => {
                tracing::warn!(
                    target: "nexus::claude_native_forwarder",
                    error = %error,
                    "failed to list active Claude runtimes for forwarder adoption"
                );
                return;
            }
        };
        for runtime in runtimes {
            let session = SessionId(runtime.runtime_id);
            self.spawn_claude_native_forwarder_if_needed(&session).await;
            self.reconcile_adopted_turn_presence(&session).await;
        }
    }

    /// Reattach daemon-owned stream observers for active headed OpenCode runtimes after a daemon
    /// restart. This is adoption only: it does not relaunch OpenCode or mutate tmux state.
    pub async fn adopt_active_opencode_forwarders(&self) {
        let runtimes = match AgentRuntimes::new(&self.store)
            .list_active_by_harness_transport("opencode", "pty")
            .await
        {
            Ok(rows) => rows,
            Err(error) => {
                tracing::warn!(
                    target: "nexus::opencode_native_forwarder",
                    error = %error,
                    "failed to list active OpenCode runtimes for forwarder adoption"
                );
                return;
            }
        };
        for runtime in runtimes {
            let session = SessionId(runtime.runtime_id);
            self.spawn_opencode_native_forwarder_if_needed(&session)
                .await;
        }
    }

    /// Reattach daemon-owned stream observers for active headed Hermes runtimes after a daemon
    /// restart. This is adoption only: it does not relaunch Hermes or mutate tmux state.
    pub async fn adopt_active_hermes_forwarders(&self) {
        let runtimes = match AgentRuntimes::new(&self.store)
            .list_active_by_harness_transport("hermes", "pty")
            .await
        {
            Ok(rows) => rows,
            Err(error) => {
                tracing::warn!(
                    target: "nexus::hermes_native_forwarder",
                    error = %error,
                    "failed to list active Hermes runtimes for forwarder adoption"
                );
                return;
            }
        };
        for runtime in runtimes {
            let session = SessionId(runtime.runtime_id);
            self.spawn_hermes_native_forwarder_if_needed(&session).await;
        }
    }

    pub(crate) async fn agent_name_for_runtime(
        &self,
        session: &SessionId,
    ) -> Result<Option<String>, NexusError> {
        let Some(runtime) = AgentRuntimes::new(&self.store)
            .find_by_runtime_id(&session.0)
            .await?
        else {
            return Ok(None);
        };
        Ok(Agents::new(&self.store)
            .find_by_id(&runtime.agent_id)
            .await?
            .and_then(|agent| agent.name))
    }

    /// Start the headed Claude native JSONL forwarder once for a session. This is called from
    /// launch, revive, and boot adoption so already-running Claude TUIs continue feeding
    /// `stream_events` without requiring a relaunch.
    pub(crate) async fn spawn_claude_native_forwarder_if_needed(&self, session: &SessionId) {
        self.spawn_claude_native_forwarder_with_model_reporting(session, true)
            .await;
    }

    /// Start the headed Claude native JSONL forwarder, optionally deferring captured model
    /// reporting attachment until the runtime is marked live/online (e.g. cold-boot
    /// `startup_revive` readiness window, T-1130).
    pub(crate) async fn spawn_claude_native_forwarder_with_model_reporting(
        &self,
        session: &SessionId,
        attach_model_reporting: bool,
    ) {
        const HARNESS: &str = "claude";
        let Some(w) = &self.loop_wiring else { return };
        // Capture before path/identity reads. A late attachment must never borrow NEW's owner.
        let completion = self
            .pty
            .as_ref()
            .map(|supervisor| supervisor.claude_turn_completion(session));
        let shutdown = match self.pty.as_ref().zip(completion.as_ref()) {
            Some((supervisor, owner)) => {
                // Owner capture above must precede this await. The synchronous owner gate then
                // rejects OLD if a replacement appeared while waiting for the same Store guard.
                let transition = w.store.lock_presence_transition().await;
                supervisor
                    .with_claude_owner(session, owner, || {
                        w.claim_native_forwarder_for_owner_with_shutdown(
                            HARNESS,
                            session,
                            owner.owner_id(),
                            &transition,
                        )
                    })
                    .flatten()
            }
            None => w.claim_native_forwarder_with_shutdown(HARNESS, session).await,
        };
        let Some(shutdown) = shutdown else {
            tracing::debug!(
                target: "nexus::claude_native_forwarder",
                session = %session,
                "Claude native forwarder already running"
            );
            return;
        };
        let release = || match &completion {
            Some(owner) => w.release_native_forwarder_for_owner(HARNESS, session, owner.owner_id()),
            None => w.release_native_forwarder(HARNESS, session),
        };

        let paths = match claude_native_paths_for_runtime(&self.store, session).await {
            Ok(paths) => paths,
            Err(error) => {
                release();
                tracing::warn!(
                    target: "nexus::claude_native_forwarder",
                    session = %session,
                    error = %error,
                    "failed to resolve Claude native bridge paths"
                );
                return;
            }
        };
        let tool_events = if let Some(publisher) = w.gateway_stream.clone() {
            match self.agent_name_for_runtime(session).await {
                Ok(Some(agent_name)) => Some(Arc::new(GatewayClaudeToolObservationSink::new(
                    publisher, agent_name,
                ))
                    as Arc<dyn nexus_harness_claude::native::forwarder::ClaudeToolObservationSink>),
                Ok(None) => {
                    tracing::debug!(
                        target: "nexus::claude_native_forwarder",
                        session = %session,
                        "skipping Claude tool-call developer events; runtime has no agent name"
                    );
                    None
                }
                Err(error) => {
                    tracing::warn!(
                        target: "nexus::claude_native_forwarder",
                        session = %session,
                        error = %error,
                        "skipping Claude tool-call developer events; failed to resolve agent name"
                    );
                    None
                }
            }
        } else {
            None
        };
        if let Some(owner) = &completion {
            if !owner.is_current() {
                release();
                return;
            }
            owner.set_setup_kick(self.setup_monitor_kick.clone());
            let agent_id = Sessions::new(&self.store)
                .find_by_session_id(session)
                .await
                .ok()
                .flatten()
                .and_then(|row| row.agent_id)
                .filter(|id| !id.trim().is_empty());
            if !owner.is_current() {
                release();
                return;
            }
            owner.attach_subagent_registry(session.0.clone(), agent_id, self.subagents.clone());
            owner.attach_hook_source(paths.hook_log_path.clone());
            let mut claude_session_id =
                nexus_harness_claude::storage::ClaudeRuntimeStateRepo::new(&self.store)
                    .find_by_runtime_id(session)
                    .await
                    .ok()
                    .flatten()
                    .and_then(|state| state.claude_session_id)
                    .filter(|id| !id.trim().is_empty());
            if claude_session_id.is_none() {
                claude_session_id = IdentitySessions::new(&self.store)
                    .find(&session.0)
                    .await
                    .ok()
                    .flatten()
                    .and_then(|row| row.native_resume_key)
                    .filter(|id| !id.trim().is_empty());
            }
            if claude_session_id.is_some() {
                owner.attach_resume_identity(claude_session_id);
            }
            owner.seed_adopted_idle(&paths.hook_log_path);
            if !owner.is_current() {
                release();
                return;
            }
        }
        if attach_model_reporting {
            if let Some(owner) = &completion {
                if let Err(error) = self
                    .attach_claude_model_reporting(session, owner, &paths)
                    .await
                {
                    // Display/archive are independent from model admission. The failed captured
                    // setup already revoked its claim and left modeled input unavailable; keep
                    // forwarding native output without fabricating a reporting fallback.
                    tracing::warn!(session=%session,error=%error,"failed to attach captured Claude model reporting");
                }
            }
        }
        let attach = || {
            let handle = spawn_headed_native_b_with_shutdown(
                self.store.clone(),
                session.clone(),
                paths,
                w.events.clone(),
                w.bell.clone(),
                DEFAULT_CLAUDE_NATIVE_FORWARDER_POLL_MS,
                tool_events,
                completion.clone(),
                shutdown,
            );
            match &completion {
                Some(owner) => {
                    w.track_native_forwarder_for_owner(HARNESS, session, owner.owner_id(), handle)
                }
                None => w.track_native_forwarder(HARNESS, session, handle),
            }
        };
        if let Some((supervisor, owner)) = self.pty.as_ref().zip(completion.as_ref()) {
            if supervisor
                .with_claude_owner(session, owner, attach)
                .is_none()
            {
                release();
            }
        } else {
            attach();
        }
    }

    /// Start the headed Antigravity native hook/transcript forwarder once for a session.
    pub(crate) async fn spawn_antigravity_native_forwarder_if_needed(&self, session: &SessionId) {
        self.spawn_antigravity_native_forwarder_with_model_reporting(session, true)
            .await;
    }

    /// Start the headed Antigravity native hook/transcript forwarder, optionally deferring
    /// captured model reporting attachment until the runtime is marked live/online (T-1130).
    pub(crate) async fn spawn_antigravity_native_forwarder_with_model_reporting(
        &self,
        session: &SessionId,
        attach_model_reporting: bool,
    ) {
        const HARNESS: &str = "agy";
        let Some(w) = &self.loop_wiring else { return };
        let completion = self
            .pty
            .as_ref()
            .map(|supervisor| supervisor.antigravity_turn_completion(session));
        let shutdown = match self.pty.as_ref().zip(completion.as_ref()) {
            Some((supervisor, owner)) => {
                let transition = w.store.lock_presence_transition().await;
                supervisor
                    .with_antigravity_owner(session, owner, || {
                        w.claim_native_forwarder_for_owner_with_shutdown(
                            HARNESS,
                            session,
                            owner.owner_id(),
                            &transition,
                        )
                    })
                    .flatten()
            }
            None => w.claim_native_forwarder_with_shutdown(HARNESS, session).await,
        };
        let Some(shutdown) = shutdown else {
            tracing::debug!(
                target: "nexus::antigravity_native_forwarder",
                session = %session,
                "Antigravity native forwarder already running"
            );
            return;
        };
        let release = || match &completion {
            Some(owner) => w.release_native_forwarder_for_owner(HARNESS, session, owner.owner_id()),
            None => w.release_native_forwarder(HARNESS, session),
        };

        let paths = match antigravity_native_paths_for_runtime(&self.store, session).await {
            Ok(paths) => paths,
            Err(error) => {
                release();
                tracing::warn!(
                    target: "nexus::antigravity_native_forwarder",
                    session = %session,
                    error = %error,
                    "failed to resolve Antigravity native bridge paths"
                );
                return;
            }
        };
        let tool_events = if let Some(publisher) = w.gateway_stream.clone() {
            match self.agent_name_for_runtime(session).await {
                Ok(Some(agent_name)) => Some(Arc::new(GatewayAntigravityToolObservationSink::new(
                    publisher, agent_name,
                ))
                    as Arc<
                        dyn nexus_harness_antigravity::native::forwarder::AntigravityToolObservationSink,
                    >),
                Ok(None) => None,
                Err(error) => {
                    tracing::warn!(
                        target: "nexus::antigravity_native_forwarder",
                        session = %session,
                        error = %error,
                        "skipping Antigravity tool-call developer events; failed to resolve agent name"
                    );
                    None
                }
            }
        } else {
            None
        };
        let (launch_cwd, known_resume_key, resolved_agent_id) = {
            let session_row = Sessions::new(&self.store)
                .find_by_session_id(session)
                .await
                .ok()
                .flatten();
            let capsule_key = if self.store.has_split_authority() {
                IdentitySessions::new(&self.store)
                    .find(&session.0)
                    .await
                    .ok()
                    .flatten()
                    .and_then(|c| c.native_resume_key)
            } else {
                None
            };
            let cwd = session_row
                .as_ref()
                .and_then(|row| row.cwd.as_deref())
                .map(std::path::PathBuf::from);
            let key = capsule_key.or_else(|| {
                session_row
                    .as_ref()
                    .and_then(|row| row.harness_session_id.clone())
            });
            let agent_id = session_row
                .as_ref()
                .and_then(|row| row.agent_id.clone())
                .filter(|id| !id.trim().is_empty())
                .unwrap_or_else(|| session.0.clone());
            (cwd, key, agent_id)
        };
        let baseline =
            match nexus_harness_antigravity::storage::AntigravityRuntimeStateRepo::new(&self.store)
                .ensure_adopted_baseline_default(
                    session,
                    &paths,
                    launch_cwd.as_deref(),
                    known_resume_key.as_deref(),
                )
                .await
            {
                Ok(state) => state,
                Err(error) => {
                    release();
                    tracing::warn!(
                        session = %session,
                        error = %error,
                        "failed to restore native sidecar baseline before enabling forwarder"
                    );
                    return;
                }
            };
        if let Some(owner) = &completion {
            if !owner.is_current() {
                release();
                return;
            }
            owner.set_setup_kick(self.setup_monitor_kick.clone());
            owner.attach_subagent_registry(
                session.0.clone(),
                Some(resolved_agent_id.clone()),
                self.subagents.clone(),
            );
            owner.attach_hook_source(paths.hook_log_path.clone());
            owner.attach_resume_identity(baseline.antigravity_session_id.or(known_resume_key));
            owner.seed_adopted_idle(&paths.hook_log_path);
            if !owner.is_current() {
                release();
                return;
            }
            if attach_model_reporting {
                if let Err(error) = self
                    .attach_antigravity_model_reporting(session, owner, &paths)
                    .await
                {
                    tracing::warn!(
                        session = %session,
                        error = %error,
                        "failed to attach captured Antigravity model reporting"
                    );
                }
            }
        }
        let approval_tracker = self
            .hook_decisions
            .as_ref()
            .or_else(|| self.shared_hook_decisions.get())
            .zip(self.pty.as_ref().and_then(|s| s.terminal_screen(session)))
            .map(|(broker, screen)| {
                crate::daemon::hook_decisions::ScreenApprovalTracker::new(
                    broker.clone(),
                    resolved_agent_id.clone(),
                    session.0.clone(),
                    session.0.clone(),
                    screen,
                    nexus_harness_antigravity::native::approval::agy_screen_approval_detector(),
                )
                .with_cwd(
                    launch_cwd
                        .as_ref()
                        .map(|p| p.to_string_lossy().into_owned()),
                )
            });
        let attach = || {
            let handle = spawn_headed_native_a_with_shutdown(
                self.store.clone(),
                session.clone(),
                paths,
                w.events.clone(),
                w.bell.clone(),
                DEFAULT_ANTIGRAVITY_NATIVE_FORWARDER_POLL_MS,
                tool_events,
                completion.clone(),
                approval_tracker,
                shutdown,
            );
            match &completion {
                Some(owner) => {
                    w.track_native_forwarder_for_owner(HARNESS, session, owner.owner_id(), handle)
                }
                None => w.track_native_forwarder(HARNESS, session, handle),
            }
        };
        if let Some((supervisor, owner)) = self.pty.as_ref().zip(completion.as_ref()) {
            if supervisor
                .with_antigravity_owner(session, owner, attach)
                .is_none()
            {
                release();
            }
        } else {
            attach();
        }
    }

    /// Start the headed OpenCode native SQLite event forwarder once for a session.
    pub(crate) async fn spawn_opencode_native_forwarder_if_needed(&self, session: &SessionId) {
        let Some(w) = &self.loop_wiring else { return };
        let Some(shutdown) = w.claim_native_forwarder_with_shutdown("opencode", session).await
        else {
            tracing::debug!(
                target: "nexus::opencode_native_forwarder",
                session = %session,
                "OpenCode native forwarder already running"
            );
            return;
        };

        match OpenCodeRuntimeStateRepo::new(&self.store)
            .find_by_runtime_id(session)
            .await
        {
            Ok(Some(_)) => {}
            Ok(None) => {
                w.release_native_forwarder("opencode", session);
                tracing::debug!(
                    target: "nexus::opencode_native_forwarder",
                    session = %session,
                    "no OpenCode runtime sidecar state; not starting forwarder"
                );
                return;
            }
            Err(error) => {
                w.release_native_forwarder("opencode", session);
                tracing::warn!(
                    target: "nexus::opencode_native_forwarder",
                    session = %session,
                    error = %error,
                    "failed to resolve OpenCode native state"
                );
                return;
            }
        }

        let tool_events = if let Some(publisher) = w.gateway_stream.clone() {
            match self.agent_name_for_runtime(session).await {
                Ok(Some(agent_name)) => Some(Arc::new(GatewayOpenCodeToolObservationSink::new(
                    publisher, agent_name,
                ))
                    as Arc<dyn OpenCodeToolObservationSink>),
                Ok(None) => {
                    tracing::debug!(
                        target: "nexus::opencode_native_forwarder",
                        session = %session,
                        "skipping OpenCode tool-call developer events; runtime has no agent name"
                    );
                    None
                }
                Err(error) => {
                    tracing::warn!(
                        target: "nexus::opencode_native_forwarder",
                        session = %session,
                        error = %error,
                        "skipping OpenCode tool-call developer events; failed to resolve agent name"
                    );
                    None
                }
            }
        } else {
            None
        };

        let handle = spawn_headed_native_c_with_shutdown(
            self.store.clone(),
            session.clone(),
            w.events.clone(),
            w.bell.clone(),
            DEFAULT_OPENCODE_NATIVE_FORWARDER_POLL_MS,
            tool_events,
            shutdown,
        );
        w.track_native_forwarder("opencode", session, handle);
    }

    /// Start the headed Hermes native SQLite message forwarder once for a session.
    pub(crate) async fn spawn_hermes_native_forwarder_if_needed(&self, session: &SessionId) {
        let Some(w) = &self.loop_wiring else { return };
        let Some(shutdown) = w.claim_native_forwarder_with_shutdown("hermes", session).await
        else {
            tracing::debug!(
                target: "nexus::hermes_native_forwarder",
                session = %session,
                "Hermes native forwarder already running"
            );
            return;
        };

        match HermesRuntimeStateRepo::new(&self.store)
            .find_by_runtime_id(session)
            .await
        {
            Ok(Some(_)) => {}
            Ok(None) => {
                w.release_native_forwarder("hermes", session);
                tracing::debug!(
                    target: "nexus::hermes_native_forwarder",
                    session = %session,
                    "no Hermes runtime sidecar state; not starting forwarder"
                );
                return;
            }
            Err(error) => {
                w.release_native_forwarder("hermes", session);
                tracing::warn!(
                    target: "nexus::hermes_native_forwarder",
                    session = %session,
                    error = %error,
                    "failed to resolve Hermes native state"
                );
                return;
            }
        }

        let tool_events = if let Some(publisher) = w.gateway_stream.clone() {
            match self.agent_name_for_runtime(session).await {
                Ok(Some(agent_name)) => Some(Arc::new(GatewayHermesToolObservationSink::new(
                    publisher, agent_name,
                ))
                    as Arc<dyn HermesToolObservationSink>),
                Ok(None) => {
                    tracing::debug!(
                        target: "nexus::hermes_native_forwarder",
                        session = %session,
                        "skipping Hermes tool-call developer events; runtime has no agent name"
                    );
                    None
                }
                Err(error) => {
                    tracing::warn!(
                        target: "nexus::hermes_native_forwarder",
                        session = %session,
                        error = %error,
                        "skipping Hermes tool-call developer events; failed to resolve agent name"
                    );
                    None
                }
            }
        } else {
            None
        };

        let handle = spawn_headed_native_d_with_shutdown(
            self.store.clone(),
            session.clone(),
            w.events.clone(),
            w.bell.clone(),
            DEFAULT_HERMES_NATIVE_FORWARDER_POLL_MS,
            tool_events,
            shutdown,
        );
        w.track_native_forwarder("hermes", session, handle);
    }

    /// Reattach the generic PTY scraper for headed runtimes that do not have a structured bridge.
    /// Harnesses whose contract reports a non-`Screen` runtime (`uses_structured_output`) deliver
    /// rows through their own bridge/forwarder, so they must not also receive PTY screen-scraped
    /// stream rows during daemon boot adoption. Unknown tokens resolve to `Screen` and keep the
    /// scraper.
    pub(crate) async fn spawn_generic_pty_reader_if_needed(
        &self,
        session: &SessionId,
        harness: &str,
    ) {
        if !matches!(
            headed_runtime_from_agent_token(Some(harness)),
            HeadedRuntimeKind::Screen
        ) {
            return;
        }
        let (Some(supervisor), Some(w)) = (&self.pty, &self.loop_wiring) else {
            return;
        };
        let pty_output: broadcast::Receiver<Vec<u8>> =
            supervisor.pty_output(session).unwrap_or_else(|| {
                let (_, rx) = broadcast::channel::<Vec<u8>>(1);
                rx
            });
        w.spawn_raw_stream_writer(session, pty_output.resubscribe())
            .await;
        spawn_pty_reply_reader(
            session.clone(),
            pty_output,
            w.events.clone(),
            w.bell.clone(),
            1500,
        );
    }

    pub(crate) async fn upgrade_legacy_tmux_capsule_backend(&self, session: &SessionId) {
        if !self.store.has_split_authority() {
            return;
        }
        if let Err(error) = IdentitySessions::new(&self.store)
            .upgrade_legacy_tmux_backend(&session.0)
            .await
        {
            tracing::warn!(
                target: "nexus::revive",
                session = %session,
                error = %error,
                "failed to normalize legacy tmux backend capsule to mux"
            );
        }
    }

    pub(crate) async fn spawn_raw_stream_writer_for_terminal(&self, session: &SessionId) {
        let (Some(supervisor), Some(w)) = (&self.pty, &self.loop_wiring) else {
            return;
        };
        let Some(output) = supervisor.pty_output(session) else {
            return;
        };
        w.spawn_raw_stream_writer(session, output).await;
    }

    /// The daemon-owned [`PtySupervisor`], if this `AppState` was built by [`wire_pty`].
    /// Tests and local terminal surfaces use its backend-neutral output and terminal endpoint APIs.
    pub fn pty_supervisor(&self) -> Option<&Arc<PtySupervisor>> {
        self.pty.as_ref()
    }

    /// Whether this wiring includes the concrete ACP agent used for headless launches.
    #[doc(hidden)]
    pub fn has_acp_agent(&self) -> bool {
        self.agent_concrete.is_some()
    }
}
