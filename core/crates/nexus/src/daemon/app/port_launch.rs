//! Launch and register runtimes through the generic agent port.

use super::*;

impl AppState {
    pub(super) async fn launch_agent_via_port(
        &self,
        req: SpawnRequest,
        project: &str,
        owner: Option<&Caller>,
    ) -> Result<SpawnResponse, nexus_contracts::ContractError> {
        if let Some(cfg) = req.launch_config.as_ref() {
            cfg.validate(&[]).map_err(|msg| nexus_contracts::ContractError {
                code: nexus_contracts::codes::INVALID_PARAMS,
                message: msg,
            })?;
        }
        let resp = self.agent.launch(req.clone()).await?;
        let identity = self
            .resolve_launch_identity_for_session(&req, project, &resp.session_id)
            .await
            .map_err(|e| e.to_contract_error())?;
        if let Some(cfg) = req.launch_config.as_ref() {
            crate::daemon::launch_config::apply_launch_config_before_spawn(
                std::path::Path::new(&self.nexus_home),
                &resp.session_id,
                &identity.agent_id,
                cfg,
            )
            .await?;
        }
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
                        return self
                            .finish_fresh_launch(
                                &identity.agent_id,
                                resp.session_id,
                                admission_fence,
                            )
                            .await;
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
        self.finish_fresh_launch(&identity.agent_id, resp.session_id, admission_fence)
            .await
    }
}
