//! Enrol registered headless ACP runtimes in the daemon-owned hook record and permission decision
//! ports (`T-341` / `T-65` / `T-663` / `T-771` seam).

use std::path::PathBuf;
use std::sync::Arc;

use async_trait::async_trait;
use nexus_agent::acp_host::{AcpHostFactory, CapturedAcpAccount, CapturedAcpHost};
use nexus_agent::adapter::engine::AcpHookContext;
use nexus_common::NexusError;
use nexus_contracts::{AgentId, ContractError, SessionId};
use nexus_store::repos::{AgentRuntimes, Agents, Sessions};
use nexus_store::Store;

use crate::daemon::account_launch::{
    resolve_launch_account_with_proxy_context, ProxyLaunchContext,
};
use crate::daemon::hook_decisions::{HeadlessAcpDecisionPort, HookDecisionBroker};
use crate::daemon::plugin_runtime::PluginRuntime;
use crate::daemon::pty_supervisor::PtySupervisor;

pub(super) struct DaemonAcpHost {
    pub store: Arc<Store>,
    pub broker: Arc<HookDecisionBroker>,
    pub nexus_home: PathBuf,
    pub plugin_runtime: Arc<std::sync::RwLock<Option<Arc<PluginRuntime>>>>,
    pub pty: Option<Arc<PtySupervisor>>,
    pub ws: crate::WsSink,
}

#[async_trait]
impl AcpHostFactory for DaemonAcpHost {
    async fn capture(&self, runtime: &SessionId) -> Result<CapturedAcpHost, ContractError> {
        // Resolve the paired rows under the identity authority's writer fence (distinct from the
        // transport store's mutex on a split store). Drop the fence immediately after the paired
        // reads so plugin IPC, subprocess probes, and subsequent identity write transactions
        // (`set_account_login_handle`) never block or self-deadlock on the same non-reentrant lock.
        let (aid, harness) = {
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
                    NexusError::Invalid("ACP agent identity is disabled".into())
                        .to_contract_error(),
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
            (aid.to_string(), row.agent.unwrap_or_default())
        };
        let runtime_opt = self
            .plugin_runtime
            .read()
            .ok()
            .and_then(|guard| guard.clone());
        let proxy_ctx = match self.pty.as_ref() {
            Some(pty) => pty.prepared_proxy_launch_context(runtime, &harness),
            None => ProxyLaunchContext::Inactive,
        };
        let resolved_account = resolve_launch_account_with_proxy_context(
            &self.store,
            &self.nexus_home,
            &aid,
            Some(&runtime.0),
            &harness,
            runtime_opt.as_deref(),
            proxy_ctx,
        )
        .await
        .map_err(|e| e.to_contract_error())?;
        let program = match harness.as_str() {
            "antigravity" | "agy" => Some("agy"),
            "claude" => Some("claude"),
            "codex" => Some("codex"),
            _ => None,
        };
        if let Some(prog) = program {
            let observed = crate::daemon::account_launch::probe_harness_account_login(
                &harness,
                prog,
                None,
                &resolved_account.env_overrides,
                &resolved_account.env_unset,
            )
            .await;
            let _ = AgentRuntimes::new(&self.store)
                .set_account_login_handle(&runtime.0, observed.as_deref())
                .await;
            nexus_contracts::EventSink::project_runtime_binding(
                &self.ws,
                runtime,
                &AgentId(aid.clone()),
            )
            .await;
        }
        Ok(CapturedAcpHost {
            hooks: AcpHookContext {
                agent_id: AgentId(aid.clone()),
                runtime_id: runtime.clone(),
                record_port: self.broker.clone(),
                permission_port: Some(Arc::new(HeadlessAcpDecisionPort::new(
                    self.broker.clone(),
                    &aid,
                ))),
            },
            account: CapturedAcpAccount {
                account_ref: resolved_account.account_ref,
                expected_account: resolved_account.expected_handle,
                env_overrides: resolved_account.env_overrides,
                env_unset: resolved_account.env_unset,
            },
        })
    }
}

impl super::AppState {
    #[doc(hidden)]
    pub async fn capture_acp_host_for_test(
        &self,
        runtime: &SessionId,
    ) -> Result<Option<CapturedAcpHost>, ContractError> {
        match self.agent_concrete.as_ref() {
            Some(agent) => agent.capture_acp_host_for_test(runtime).await,
            None => Ok(None),
        }
    }
}

#[path = "../../../tests/unit/acp_host_capture.rs"]
mod capture_tests;
