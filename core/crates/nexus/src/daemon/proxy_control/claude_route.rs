//! Headed Claude live proxy route preparation, witness acknowledgement, and explicit refusals.
//!
//! When proxy routing is opted in for headed Claude (`NEXUS_PROXY_CLAUDE_ENABLED=1`), Core
//! verifies the registered `@egregore/nexus-proxy` plugin, refuses clearly with
//! `proxy_not_installed` or `proxy_unavailable` if absent/unhealthy (no silent direct fallback),
//! reserves a per-session Claude route via Control v1 (`launch` + `renew`), acknowledges the
//! first-request witness (`witness.next` -> `witness.ack`), and returns `ANTHROPIC_BASE_URL`
//! pointing at the proxy's fixed model listener.

use std::sync::Arc;
use std::time::Duration;

use nexus_common::{new_proxy_opaque_id, sha256_hex};
use nexus_contracts::{ContractError, ProxyProtocol};
use serde_json::json;
use tokio::task::JoinHandle;

use super::client::{system_clock_ms, ControlClient, ControlClientError};
use super::discovery::resolve_ready_control;
use crate::daemon::AppState;

const ROUTE_LEASE_MS: u64 = 60_000;
const ROUTE_RENEW_INTERVAL_SECS: u64 = 15;

/// Explicit opt-in flag for routing headed Claude launches through `@egregore/nexus-proxy`.
pub fn proxy_claude_enabled() -> bool {
    std::env::var("NEXUS_PROXY_CLAUDE_ENABLED")
        .ok()
        .as_deref()
        == Some("1")
}

/// Active per-session headed Claude proxy route. Dropping aborts the background witness/renewal
/// task; call [`Self::retire`] for explicit Control v1 retirement.
pub struct ClaudeProxyRoute {
    pub base_url: String,
    pub binding_id: String,
    pub instance_id: String,
    client: Arc<ControlClient>,
    bg_task: JoinHandle<()>,
}

impl ClaudeProxyRoute {
    /// Explicitly retire this route via Control v1 `retire` and stop background tasks.
    pub async fn retire(self) -> Result<(), ControlClientError> {
        self.bg_task.abort();
        let _ = self
            .client
            .retire(
                &self.instance_id,
                &json!({
                    "bindingId": self.binding_id,
                    "ownershipRevision": 1,
                    "reason": "stopped",
                }),
            )
            .await?;
        Ok(())
    }

    /// Synchronously stop background renewal/witness polling and best-effort retire the route
    /// via Control v1 `retire` on the active Tokio runtime (if any).
    pub fn retire_in_background(self) {
        self.bg_task.abort();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let client = Arc::clone(&self.client);
            let instance_id = self.instance_id.clone();
            let binding_id = self.binding_id.clone();
            handle.spawn(async move {
                let _ = client
                    .retire(
                        &instance_id,
                        &json!({
                            "bindingId": binding_id,
                            "ownershipRevision": 1,
                            "reason": "stopped",
                        }),
                    )
                    .await;
            });
        }
    }
}

impl Drop for ClaudeProxyRoute {
    fn drop(&mut self) {
        self.bg_task.abort();
    }
}

fn new_route_token_hex() -> String {
    let mut raw = [0u8; 32];
    crate::daemon::daemon_ipc::fill_csprng_bytes(&mut raw);
    let token = hex::encode(raw);
    raw.fill(0);
    token
}

fn refusal(code: &str, message: &str) -> ContractError {
    ContractError {
        code: -32004,
        message: format!("{code}: {message}"),
    }
}

/// Prepare an authenticated headed-Claude proxy route on the registered `@egregore/nexus-proxy`.
///
/// Fails closed with `proxy_not_installed` or `proxy_unavailable` — never silently falls back to
/// direct upstream traffic.
pub async fn prepare_claude_proxy_route(
    state: &AppState,
    agent_id: &str,
    session_id: &str,
    runtime_id: &str,
) -> Result<ClaudeProxyRoute, ContractError> {
    let ready = resolve_ready_control(state)
        .await
        .map_err(|err| refusal(err.code.as_str(), &err.message))?;
    if !ready.protocols.contains(&ProxyProtocol::AnthropicMessages) {
        return Err(refusal(
            "proxy_unavailable",
            "Nexus Proxy grant does not authorize anthropic.messages for headed Claude.",
        ));
    }

    let client = Arc::new(ready.client);
    let instance_id = ready.instance_id;
    let binding_id = new_proxy_opaque_id();
    let route_token = new_route_token_hex();
    let native_digest = sha256_hex(session_id.as_bytes());
    let now_ms = system_clock_ms();

    client
        .launch(
            &instance_id,
            &json!({
                "binding": {
                    "bindingId": binding_id,
                    "agentId": agent_id,
                    "sessionId": session_id,
                    "runtimeId": runtime_id,
                    "incarnation": 1,
                    "launchGeneration": 1,
                    "harness": "claude",
                },
                "routeToken": route_token,
                "protocol": "anthropic.messages",
                "routeSuffix": "claude",
                "ownershipRevision": 1,
                "leaseExpiresAtMs": now_ms.saturating_add(ROUTE_LEASE_MS),
                "nativeInstanceDigest": null,
            }),
        )
        .await
        .map_err(|err| refusal("proxy_unavailable", &format!("proxy launch failed: {err}")))?;

    client
        .renew(
            &instance_id,
            &json!({
                "bindingId": binding_id,
                "ownershipRevision": 1,
                "nativeInstanceDigest": native_digest,
                "leaseExpiresAtMs": system_clock_ms().saturating_add(ROUTE_LEASE_MS),
            }),
        )
        .await
        .map_err(|err| refusal("proxy_unavailable", &format!("proxy renew failed: {err}")))?;

    let base_url = format!("http://127.0.0.1:{}/a/{}/claude", ready.model_port, route_token);

    let bg_client = Arc::clone(&client);
    let bg_instance = instance_id.clone();
    let bg_binding = binding_id.clone();
    let bg_digest = native_digest;
    let bg_task = tokio::spawn(async move {
        // 1. Wait for and acknowledge the first-request witness so the first Claude API call
        //    is admitted deterministically.
        let mut witness_acked = false;
        let mut next_renew = tokio::time::Instant::now() + Duration::from_secs(ROUTE_RENEW_INTERVAL_SECS);
        loop {
            if !witness_acked {
                match bg_client
                    .witness_next(
                        &bg_instance,
                        &json!({
                            "bindingId": bg_binding,
                            "afterWitnessId": null,
                            "waitMs": 5000,
                        }),
                        8_000,
                    )
                    .await
                {
                    Ok(reply) => {
                        if let Some(witness_id) = reply
                            .get("witness")
                            .and_then(|w| w.get("witnessId"))
                            .and_then(|v| v.as_str())
                        {
                            if bg_client
                                .witness_ack(
                                    &bg_instance,
                                    &json!({
                                        "bindingId": bg_binding,
                                        "witnessId": witness_id,
                                        "ownershipRevision": 1,
                                    }),
                                )
                                .await
                                .is_ok()
                            {
                                witness_acked = true;
                            }
                        }
                    }
                    Err(_) => {
                        tokio::time::sleep(Duration::from_millis(250)).await;
                    }
                }
            } else {
                tokio::time::sleep_until(next_renew).await;
            }
            if tokio::time::Instant::now() >= next_renew {
                let _ = bg_client
                    .renew(
                        &bg_instance,
                        &json!({
                            "bindingId": bg_binding,
                            "ownershipRevision": 1,
                            "nativeInstanceDigest": bg_digest,
                            "leaseExpiresAtMs": system_clock_ms().saturating_add(ROUTE_LEASE_MS),
                        }),
                    )
                    .await;
                next_renew = tokio::time::Instant::now() + Duration::from_secs(ROUTE_RENEW_INTERVAL_SECS);
            }
        }
    });

    Ok(ClaudeProxyRoute {
        base_url,
        binding_id,
        instance_id,
        client,
        bg_task,
    })
}
