//! Republish durable projection state after the Gateway accepts a loss boundary (T-1004).
//!
//! The daemon's Gateway projection backlog is bounded and in memory. While the Gateway is down or
//! slow it evicts unacknowledged events behind an explicit gap, and evicted events are never
//! replayed. Once the Gateway ACKs past that gap the backlog requests a resync, and this module
//! re-emits the current durable state those events carried: every identity and every active
//! thread with its membership. The Gateway applies them as ordinary idempotent upserts, so a
//! roster export or a thread lookup sees agents and threads created while it was away.

use std::sync::Arc;

use nexus_common::{new_binding_id, now};
use nexus_contracts::{EventSink, GatewayProjectionEffect, GatewayProjectionKind};
use nexus_store::repos::{Agents, Threads};
use nexus_store::Store;
use tokio::sync::Notify;

/// Counts from one republish pass.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ProjectionStateResyncReport {
    pub identities: usize,
    pub threads: usize,
    pub failures: usize,
}

/// Re-emit every durable identity and every active thread (declaration, then membership).
///
/// Best effort per row: one unreadable row is counted and skipped, never aborting the pass.
pub async fn republish_projection_state(
    store: &Store,
    events: &dyn EventSink,
) -> ProjectionStateResyncReport {
    let mut report = ProjectionStateResyncReport::default();

    match Agents::new(store).list(None, true).await {
        Ok(agents) => {
            for agent in agents {
                match nexus_identity::service::identity_upserted_payload(store, &agent).await {
                    Ok(payload) => {
                        events
                            .project(GatewayProjectionEffect {
                                event_id: format!(
                                    "identity:{}:resync:{}",
                                    agent.agent_id,
                                    new_binding_id()
                                ),
                                occurred_at: now(),
                                kind: GatewayProjectionKind::IdentityUpserted,
                                payload,
                            })
                            .await;
                        report.identities += 1;
                    }
                    Err(error) => {
                        report.failures += 1;
                        tracing::warn!(
                            target: "nexus::gateway_projection",
                            agent_id = %agent.agent_id,
                            %error,
                            "failed to republish identity after projection loss"
                        );
                    }
                }
            }
        }
        Err(error) => {
            report.failures += 1;
            tracing::warn!(
                target: "nexus::gateway_projection",
                %error,
                "failed to list identities for projection resync"
            );
        }
    }

    match Threads::new(store).list().await {
        Ok(threads) => {
            for thread in threads {
                match nexus_bus::service::thread_projection_effects(store, &thread).await {
                    Ok(effects) => {
                        for effect in effects {
                            events.project(effect).await;
                        }
                        report.threads += 1;
                    }
                    Err(error) => {
                        report.failures += 1;
                        tracing::warn!(
                            target: "nexus::gateway_projection",
                            thread = %thread.name,
                            %error,
                            "failed to republish thread after projection loss"
                        );
                    }
                }
            }
        }
        Err(error) => {
            report.failures += 1;
            tracing::warn!(
                target: "nexus::gateway_projection",
                %error,
                "failed to list threads for projection resync"
            );
        }
    }

    report
}

/// Run [`republish_projection_state`] each time `resync` is notified. Notifications that arrive
/// during a pass coalesce into one follow-up pass.
pub fn spawn_projection_state_resync(
    store: Arc<Store>,
    events: Arc<dyn EventSink>,
    resync: Arc<Notify>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            resync.notified().await;
            let report = republish_projection_state(&store, events.as_ref()).await;
            tracing::info!(
                target: "nexus::gateway_projection",
                identities = report.identities,
                threads = report.threads,
                failures = report.failures,
                "republished projection state after the Gateway accepted a loss boundary"
            );
        }
    })
}
