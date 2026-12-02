//! Enrol registered headless ACP bindings in the existing operator decision broker.

use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use nexus_agent::acp_host::{AcpHostFactory, CapturedAcpHost};
use nexus_agent::adapter::engine::AcpHookContext;
use nexus_common::NexusError;
use nexus_contracts::{AgentId, ContractError, SessionId};
use nexus_harness_core::{
    ElicitationBrokerPort, ElicitationDecisionOutcome, ElicitationRequestRecord, HookDecisionPort,
    HookPortError, NativeElicitationSignal, PermissionDecisionOutcome, PermissionRequestRecord,
};
use nexus_store::repos::{AgentRuntimes, Agents, Sessions};
use nexus_store::Store;

use crate::daemon::hook_decisions::{AgentDecisionPort, HookDecisionBroker};

pub(super) struct DaemonAcpHost {
    pub store: Arc<Store>,
    pub broker: Arc<HookDecisionBroker>,
    pub nexus_home: PathBuf,
}

/// Native records keep their original conversation root. Only the host's broker-facing copy
/// uses the canonical Lens routing session, so native provenance and response ownership survive.
struct RuntimeAcpPorts {
    agent_id: String,
    runtime_id: String,
    broker: Arc<HookDecisionBroker>,
    permission: AgentDecisionPort,
}

impl RuntimeAcpPorts {
    fn permission(
        &self,
        mut request: PermissionRequestRecord,
    ) -> Result<PermissionRequestRecord, HookPortError> {
        if request.runtime_id != self.runtime_id {
            return Err(HookPortError::DecisionUnavailable(
                "ACP permission runtime does not match its captured host".into(),
            ));
        }
        request.session_id = self.runtime_id.clone();
        Ok(request)
    }

    fn elicitation(
        &self,
        mut request: ElicitationRequestRecord,
    ) -> Result<ElicitationRequestRecord, HookPortError> {
        if request.agent_id != self.agent_id {
            return Err(HookPortError::DecisionUnavailable(
                "ACP question agent does not match its captured host".into(),
            ));
        }
        request.permission_record = self.permission(request.permission_record)?;
        request.acp_params["sessionId"] = serde_json::Value::String(self.runtime_id.clone());
        Ok(request)
    }
}

#[async_trait]
impl HookDecisionPort for RuntimeAcpPorts {
    async fn request_permission(
        &self,
        request: PermissionRequestRecord,
    ) -> Result<PermissionDecisionOutcome, HookPortError> {
        self.permission
            .request_permission(self.permission(request)?)
            .await
    }

    async fn request_permission_unless_resolved(
        &self,
        request: PermissionRequestRecord,
        resolved: Arc<std::sync::atomic::AtomicBool>,
    ) -> Result<PermissionDecisionOutcome, HookPortError> {
        self.permission
            .request_permission_unless_resolved(self.permission(request)?, resolved)
            .await
    }

    fn dismiss_answered_elsewhere(&self, request_id: &str) -> bool {
        self.permission.dismiss_answered_elsewhere(request_id)
    }

    fn retire_offer(&self, request_id: &str) -> bool {
        self.permission.retire_offer(request_id)
    }
}

#[async_trait]
impl ElicitationBrokerPort for RuntimeAcpPorts {
    async fn request_elicitation(
        &self,
        request: ElicitationRequestRecord,
    ) -> Result<ElicitationDecisionOutcome, HookPortError> {
        self.broker
            .request_elicitation(self.elicitation(request)?)
            .await
    }

    async fn request_elicitation_unless_resolved(
        &self,
        request: ElicitationRequestRecord,
        resolved: NativeElicitationSignal,
    ) -> Result<ElicitationDecisionOutcome, HookPortError> {
        self.broker
            .request_elicitation_unless_resolved(self.elicitation(request)?, resolved)
            .await
    }

    fn settle_native_elicitation(&self, request_id: &str) -> bool {
        self.broker.settle_native_elicitation(request_id)
    }

    fn retire_offer(&self, request_id: &str) -> bool {
        ElicitationBrokerPort::retire_offer(self.broker.as_ref(), request_id)
    }
}

fn component(value: &str) -> Result<&str, ContractError> {
    let mut parts = Path::new(value).components();
    match (parts.next(), parts.next()) {
        (Some(Component::Normal(_)), None) if !value.is_empty() => Ok(value),
        _ => Err(NexusError::Invalid("invalid ACP bootstrap identity".into()).to_contract_error()),
    }
}

#[async_trait]
impl AcpHostFactory for DaemonAcpHost {
    async fn capture(&self, runtime: &SessionId) -> Result<CapturedAcpHost, ContractError> {
        // Resolve the paired rows under the identity authority's writer fence (distinct from the
        // transport store's mutex on a split store). No adapter constructor, filesystem bootstrap
        // or operator callback runs while this guard is held.
        let _identity_fence = self.store.lock_identity_write().await;
        let row = Sessions::new(&self.store)
            .find_by_session_id(runtime)
            .await
            .map_err(|e| e.to_contract_error())?
            .filter(|row| row.is_agent())
            .ok_or_else(|| {
                NexusError::Invalid("ACP runtime is not a registered agent".into())
                    .to_contract_error()
            })?;
        let aid = row.agent_id.as_deref().ok_or_else(|| {
            NexusError::Invalid("ACP runtime has no durable agent identity".into())
                .to_contract_error()
        })?;
        let agent = Agents::new(&self.store)
            .find_by_id(aid)
            .await
            .map_err(|e| e.to_contract_error())?
            .ok_or_else(|| {
                NexusError::Invalid("ACP agent identity is absent".into()).to_contract_error()
            })?;
        if agent.disabled_at.is_some() {
            return Err(
                NexusError::Invalid("ACP agent identity is disabled".into()).to_contract_error()
            );
        }
        let current = AgentRuntimes::new(&self.store)
            .find_by_runtime_id(&runtime.0)
            .await
            .map_err(|e| e.to_contract_error())?;
        if current.as_ref().map(|row| row.agent_id.as_str()) != Some(aid) {
            return Err(
                NexusError::Invalid("ACP runtime identity changed before capture".into())
                    .to_contract_error(),
            );
        }
        let workspace_bootstrap = self
            .nexus_home
            .join("agents")
            .join(component(aid)?)
            .join("sessions")
            .join(component(&runtime.0)?);
        let ports = Arc::new(RuntimeAcpPorts {
            agent_id: aid.to_string(),
            runtime_id: runtime.0.clone(),
            broker: self.broker.clone(),
            permission: AgentDecisionPort::new(self.broker.clone(), aid),
        });
        Ok(CapturedAcpHost {
            hooks: AcpHookContext {
                agent_id: AgentId(aid.to_string()),
                runtime_id: runtime.clone(),
                permission_port: ports.clone(),
                record_port: self.broker.clone(),
                elicitation_port: ports,
            },
            workspace_bootstrap,
        })
    }
}

#[path = "../../../tests/unit/acp_host_capture.rs"]
mod capture_tests;
