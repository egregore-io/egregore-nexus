//! Launch and register runtimes through the generic agent port.

use super::*;

impl AppState {
    pub(super) async fn launch_agent_via_port(
        &self,
        req: SpawnRequest,
        project: &str,
        owner: Option<&Caller>,
    ) -> Result<SpawnResponse, nexus_contracts::ContractError> {
        let pre_session = nexus_common::new_session_id();
        let pre_identity = self
            .resolve_launch_identity_for_session(&req, project, &pre_session)
            .await
            .map_err(|e| e.to_contract_error())?;
        let pre_synced_agent_id = if let Some(cfg) = req.launch_config.as_ref() {
            cfg.validate(&[])
                .map_err(|msg| nexus_contracts::ContractError {
                    code: nexus_contracts::codes::INVALID_PARAMS,
                    message: msg,
                })?;
            // Sync Hub grants strictly before spawning whenever the durable agent_id is already
            // known (existing agent identity); for brand-new mock-port identities whose agent_id
            // derives from the returned session_id, sync right after spawn with full rollback.
            let synthesized = format!("a_{}", pre_session.0);
            if pre_identity.agent_id != synthesized {
                crate::daemon::launch_config::sync_launch_config_hub_grants(
                    std::path::Path::new(&self.nexus_home),
                    &pre_identity.agent_id,
                    cfg,
                )
                .await?;
                Some(pre_identity.agent_id.clone())
            } else {
                None
            }
        } else {
            None
        };
        let resp = self.agent.launch(req.clone()).await?;
        let identity = self
            .resolve_launch_identity_for_session(&req, project, &resp.session_id)
            .await
            .map_err(|e| e.to_contract_error())?;
        let mut launch_cfg_guard = if let Some(cfg) = req.launch_config.as_ref() {
            if pre_synced_agent_id.as_deref() == Some(identity.agent_id.as_str()) {
                // Hub grants already synced before spawn; persist snapshot with rollback guard.
                let previous = crate::daemon::launch_config::load_launch_config_snapshot(
                    std::path::Path::new(&self.nexus_home),
                    &resp.session_id,
                )
                .ok()
                .flatten();
                crate::daemon::launch_config::save_launch_config_snapshot(
                    std::path::Path::new(&self.nexus_home),
                    &resp.session_id,
                    cfg,
                )
                .map_err(|e| nexus_contracts::ContractError {
                    code: nexus_contracts::codes::INTERNAL_ERROR,
                    message: format!("persist launch config snapshot: {e}"),
                })?;
                Some(
                    crate::daemon::launch_config::LaunchConfigSnapshotGuard::new_armed(
                        std::path::Path::new(&self.nexus_home),
                        &resp.session_id,
                        previous,
                    ),
                )
            } else {
                Some(
                    crate::daemon::launch_config::apply_launch_config_before_spawn(
                        std::path::Path::new(&self.nexus_home),
                        &resp.session_id,
                        &identity.agent_id,
                        cfg,
                    )
                    .await?,
                )
            }
        } else {
            None
        };
        let mut admission_fence = self
            .capture_launch_admission_epoch(&identity.agent_id, &resp.session_id)
            .await;
        let client_key = Self::new_client_key();
        let registered = Self::runtime_descriptor(
            &resp.session_id,
            &identity.agent_id,
            identity.name.as_deref(),
            &identity.project,
            req.kind.clone(),
            req.role.clone(),
            req.cwd.clone(),
        );
        let prepared_initial_prompt = if let Some(template) = req.initial_prompt.as_deref() {
            Some(
                match self.prepare_initial_prompt(&registered, template).await? {
                    Some(prepared) => prepared,
                    None => {
                        self.register_prepared_runtime(&registered, &client_key, "acp", owner)
                            .await
                            .map_err(|e| e.to_contract_error())?;
                        self.wake_registered_runtime_if_admitted(&registered, admission_fence)
                            .await?;
                        self.persist_runtime_resurrection_descriptor(
                            &registered,
                            "headless",
                            "acp",
                            None,
                        )
                        .await
                        .map_err(|e| e.to_contract_error())?;
                        let result = self
                            .finish_fresh_launch(
                                &identity.agent_id,
                                resp.session_id,
                                admission_fence,
                            )
                            .await;
                        if result.is_ok() {
                            if let Some(ref mut guard) = launch_cfg_guard {
                                guard.commit();
                            }
                        }
                        return result;
                    }
                },
            )
        } else {
            None
        };
        if prepared_initial_prompt.is_some() {
            self.register_prepared_initial_prompt_runtime(&registered, &client_key, "acp", owner)
                .await?;
        } else {
            self.register_prepared_runtime(&registered, &client_key, "acp", owner)
                .await
                .map_err(|e| e.to_contract_error())?;
        }
        if let Some(prepared) = prepared_initial_prompt {
            if let Err(error) = self
                .deliver_prepared_initial_prompt(&registered, prepared, &mut admission_fence)
                .await
            {
                self.fail_initial_prompt_runtime(&registered).await;
                return Err(error);
            }
        }
        self.wake_registered_runtime_if_admitted(&registered, admission_fence)
            .await?;
        self.persist_runtime_resurrection_descriptor(&registered, "headless", "acp", None)
            .await
            .map_err(|e| e.to_contract_error())?;
        let result = self
            .finish_fresh_launch(&identity.agent_id, resp.session_id, admission_fence)
            .await;
        if result.is_ok() {
            if let Some(ref mut guard) = launch_cfg_guard {
                guard.commit();
            }
        }
        result
    }
}
