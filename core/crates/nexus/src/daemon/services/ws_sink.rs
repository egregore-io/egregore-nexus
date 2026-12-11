//! Daemon event-sink projection and gateway publication.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use sha2::{Digest, Sha256};
use tokio::sync::broadcast;
use uuid::Uuid;

use nexus_contracts::{
    EventSink, GatewayProjectionEffect, GatewayProjectionKind, Notification, WsEvent,
    JSONRPC_VERSION,
};
use nexus_store::repos::{
    AgentAccessGrants, AgentRuntimes, Agents, AppendOutcome, ChildStreamBounds, ChildStreamEvents,
    DaemonState, IdentitySessions, Sessions,
};
use nexus_store::Store;

use crate::daemon::transcript_archive::archive_codex_once;

const MAX_PROJECTION_REREAD_ATTEMPTS: usize = 8;

#[derive(Default)]
struct ProjectionDiffCache {
    daemon_epoch: Option<String>,
    invalidation_gen: u64,
    identities: HashMap<String, serde_json::Value>,
    runtimes: HashMap<String, serde_json::Value>,
}

impl ProjectionDiffCache {
    fn sync_epoch(
        &mut self,
        gateway_stream: Option<&crate::daemon::gateway_stream_socket::GatewayStreamPublisher>,
    ) {
        let Some(gateway_stream) = gateway_stream else {
            return;
        };
        let epoch = gateway_stream.projection_stats().daemon_epoch;
        if self.daemon_epoch.as_deref() != Some(epoch.as_str()) {
            self.daemon_epoch = Some(epoch);
            self.identities.clear();
            self.runtimes.clear();
        }
    }

    fn invalidate(&mut self, effect: &GatewayProjectionEffect) {
        match effect.kind {
            GatewayProjectionKind::IdentityUpserted
            | GatewayProjectionKind::IdentityRemoved
            | GatewayProjectionKind::IdentityMetadataUpdated => {
                if let Some(agent_id) = effect.payload.get("agentId").and_then(|v| v.as_str()) {
                    self.identities.remove(agent_id);
                }
            }
            GatewayProjectionKind::RuntimeUpserted
            | GatewayProjectionKind::RuntimeStopped
            | GatewayProjectionKind::PresenceChanged => {
                if let Some(runtime_id) = effect.payload.get("runtimeId").and_then(|v| v.as_str()) {
                    self.runtimes.remove(runtime_id);
                }
            }
            _ => {}
        }
    }
}

/// The daemon's [`EventSink`]. Every service emits `WsEvent`s through this; the sink buffers live
/// session activity in the volatile store, materializes finalized `/agent` history rows at turn
/// end, and publishes in-process notifications for local observers. Cheap to clone (the channel
/// sender is shared).
#[derive(Clone)]
pub struct WsSink {
    tx: broadcast::Sender<Notification>,
    gateway_stream: Option<crate::daemon::gateway_stream_socket::GatewayStreamPublisher>,
    /// Store for the projected ACP stream. The sink appends every `agent.update` to volatile
    /// `mem.stream_events`, then materializes compact durable `/agent` history rows on `turn_end`.
    /// `None` on the mock/test seam (no DB) means broadcast-only, no persistence.
    store: Option<Arc<Store>>,
    /// Per-owner-session bounds of the volatile child lane (`mem.child_stream_events`).
    child_stream_bounds: ChildStreamBounds,
    /// The daemon boot epoch, captured once from the store's daemon state. Child lane rows are
    /// recorded only under this captured authority, never under a placeholder.
    boot_epoch: Arc<std::sync::OnceLock<String>>,
    /// Last-emitted canonical projection payloads for `project_runtime_binding`, keyed by
    /// `agent_id` / `runtime_id` and scoped to the active `daemon_epoch`.
    projection_cache: Arc<Mutex<ProjectionDiffCache>>,
    /// Serializes `project_runtime_binding` reads and cache-diff publication so concurrent calls
    /// cannot observe stale SQLite snapshots and overwrite newer cached projections.
    projection_serial: Arc<tokio::sync::Mutex<()>>,
}

fn normalize_fleet_presence(raw: Option<&str>) -> String {
    match raw.map(str::trim).filter(|s| !s.is_empty()) {
        Some(value) => {
            let lower = value.to_ascii_lowercase();
            if lower == "stopped" || lower == "offline" {
                "offline".to_string()
            } else {
                lower
            }
        }
        None => "offline".to_string(),
    }
}

pub(crate) fn build_fleet_member_row(
    session: Option<&nexus_store::types::SessionRow>,
    agent: Option<&nexus_store::types::AgentRow>,
    runtime: Option<&nexus_store::types::AgentRuntimeRow>,
    agent_id: &str,
    name: Option<&str>,
    session_id: &nexus_contracts::SessionId,
    presence_override: Option<&str>,
) -> serde_json::Value {
    let kind = session
        .map(|row| row.kind.clone())
        .unwrap_or_else(|| "agent".to_string());
    let is_agent_kind = kind == "agent" || kind.ends_with(".agent");
    let harness = runtime
        .map(|row| row.harness.as_str())
        .filter(|v| !v.trim().is_empty())
        .or_else(|| agent.and_then(|row| row.default_harness.as_deref()))
        .or_else(|| session.and_then(|row| row.agent.as_deref()))
        .map(str::trim)
        .filter(|v| !v.is_empty());
    let tier = agent
        .map(|row| row.tier.as_str())
        .or_else(|| session.map(|row| row.tier.as_str()));
    let presence = normalize_fleet_presence(
        presence_override
            .or_else(|| runtime.and_then(|row| row.presence.as_deref()))
            .or_else(|| session.and_then(|row| row.presence.as_deref())),
    );
    let resolved_name = name
        .or_else(|| agent.and_then(|row| row.name.as_deref()))
        .or_else(|| session.and_then(|row| row.name.as_deref()))
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .unwrap_or(agent_id);
    let current_work = session
        .and_then(|row| row.current_work.as_deref())
        .map(str::trim)
        .filter(|v| !v.is_empty());
    let mut obj = serde_json::json!({
        "name": resolved_name,
        "sessionId": session_id.0,
        "agentId": agent_id,
        "kind": kind,
        "presence": presence,
    });
    if is_agent_kind {
        if let Some(h) = harness {
            obj["agent"] = serde_json::json!(h);
        }
    }
    if let Some(t) = tier {
        obj["tier"] = serde_json::json!(t);
    }
    if let Some(work) = current_work {
        obj["currentWork"] = serde_json::json!(work);
    }
    obj
}

impl WsSink {
    /// New sink with a bounded broadcast buffer and an optional durable store for stream capture.
    pub fn new(capacity: usize, store: Option<Arc<Store>>) -> Self {
        let (tx, _rx) = broadcast::channel(capacity);
        WsSink {
            tx,
            gateway_stream: None,
            store,
            child_stream_bounds: ChildStreamBounds::default(),
            boot_epoch: Arc::new(std::sync::OnceLock::new()),
            projection_cache: Arc::new(Mutex::new(ProjectionDiffCache::default())),
            projection_serial: Arc::new(tokio::sync::Mutex::new(())),
        }
    }

    /// Replace the default child lane bounds with the daemon's configured values.
    pub fn with_child_stream_bounds(mut self, bounds: ChildStreamBounds) -> Self {
        self.child_stream_bounds = bounds;
        self
    }

    /// The boot epoch this daemon recorded, captured once. `None` until the daemon state holds
    /// one (or when the read fails): the child lane then records nothing rather than something
    /// under a reusable placeholder.
    async fn captured_boot_epoch(&self, store: &Store) -> Option<String> {
        if let Some(epoch) = self.boot_epoch.get() {
            return Some(epoch.clone());
        }
        match DaemonState::new(store).boot_epoch().await {
            Ok(Some(epoch)) if !epoch.is_empty() => {
                let _ = self.boot_epoch.set(epoch.clone());
                Some(epoch)
            }
            Ok(_) => None,
            Err(e) => {
                tracing::warn!(
                    target: "nexus::child_streams",
                    error = %e,
                    "boot epoch read failed; child stream update not recorded"
                );
                None
            }
        }
    }

    /// Attach the daemon-to-gateway publisher. Ordinary stream frames follow row append;
    /// an explicitly attached optional observer receives separate pre-append hook admission.
    pub fn with_gateway_stream(
        mut self,
        gateway_stream: crate::daemon::gateway_stream_socket::GatewayStreamPublisher,
    ) -> Self {
        self.gateway_stream = Some(gateway_stream);
        self
    }

    /// Return the optional daemon-to-gateway publisher used for side-channel developer events.
    pub(crate) fn gateway_stream_publisher(
        &self,
    ) -> Option<crate::daemon::gateway_stream_socket::GatewayStreamPublisher> {
        self.gateway_stream.clone()
    }

    /// Subscribe a local observer to the in-process notification stream.
    pub fn subscribe(&self) -> broadcast::Receiver<Notification> {
        self.tx.subscribe()
    }

    fn publish_projection_effect(&self, effect: GatewayProjectionEffect) {
        if let Some(gateway_stream) = &self.gateway_stream {
            gateway_stream.publish_projection(
                effect.event_id,
                effect.kind,
                effect.occurred_at,
                effect.payload,
            );
        }
    }

    /// Wrap a [`WsEvent`] into a JSON-RPC [`Notification`] (dotted `type` → `method`).
    fn to_notification(event: &WsEvent) -> Notification {
        let value = serde_json::to_value(event).unwrap_or(serde_json::Value::Null);
        let method = value
            .get("type")
            .and_then(|t| t.as_str())
            .unwrap_or("unknown")
            .to_string();
        Notification {
            jsonrpc: JSONRPC_VERSION.to_string(),
            method,
            params: Some(value),
        }
    }

    /// Project one authoritative agent lifecycle event onto the ordered fleet-status lane.
    ///
    /// Status events intentionally carry only the stable wire fields. When the daemon store is
    /// available, enrich the fleet fact after the mutation commits so subscribers receive the
    /// current display name and activity (`current_work`) from the same authoritative row.
    async fn fleet_status_observation(
        &self,
        event: &WsEvent,
    ) -> Option<crate::daemon::services::fleet_events::FleetStatusObservation> {
        use crate::daemon::services::fleet_events::FleetStatusObservation;

        match event {
            WsEvent::AgentStatus {
                session_id,
                presence,
                paused,
            } => {
                let row = match &self.store {
                    Some(store) => {
                        match Sessions::new(store).find_by_session_id(session_id).await {
                            Ok(Some(row)) if row.is_agent() => Some(row),
                            Ok(Some(_)) | Ok(None) | Err(_) => return None,
                        }
                    }
                    None => None,
                };
                Some(FleetStatusObservation {
                    lifecycle: "status",
                    agent: row.as_ref().and_then(|row| row.name.clone()),
                    session_id: session_id.clone(),
                    current_work: row.as_ref().and_then(|row| row.current_work.clone()),
                    data: Some(serde_json::json!({
                        "presence": presence,
                        "paused": paused,
                    })),
                })
            }
            WsEvent::AgentSpawned {
                session_id,
                name,
                agent_id,
            } => {
                let row = match &self.store {
                    Some(store) => {
                        match Sessions::new(store).find_by_session_id(session_id).await {
                            Ok(Some(row)) if row.is_agent() => Some(row),
                            Ok(Some(_)) | Ok(None) | Err(_) => return None,
                        }
                    }
                    None => None,
                };
                let resolved_agent_id = agent_id
                    .clone()
                    .or_else(|| row.as_ref().and_then(|r| r.agent_id.clone()));
                let (agent_row, runtime_row) = match (&self.store, resolved_agent_id.as_deref()) {
                    (Some(store), Some(aid)) => (
                        Agents::new(store).find_by_id(aid).await.ok().flatten(),
                        AgentRuntimes::new(store)
                            .find_by_runtime_id(&session_id.0)
                            .await
                            .ok()
                            .flatten(),
                    ),
                    (Some(store), None) => (
                        None,
                        AgentRuntimes::new(store)
                            .find_by_runtime_id(&session_id.0)
                            .await
                            .ok()
                            .flatten(),
                    ),
                    (None, _) => (None, None),
                };
                let resolved_name = name
                    .clone()
                    .or_else(|| agent_row.as_ref().and_then(|r| r.name.clone()))
                    .or_else(|| row.as_ref().and_then(|r| r.name.clone()));
                let member = resolved_agent_id.as_deref().map(|aid| {
                    build_fleet_member_row(
                        row.as_ref(),
                        agent_row.as_ref(),
                        runtime_row.as_ref(),
                        aid,
                        resolved_name.as_deref(),
                        session_id,
                        None,
                    )
                });
                Some(FleetStatusObservation {
                    lifecycle: "spawned",
                    agent: resolved_name,
                    session_id: session_id.clone(),
                    current_work: row.as_ref().and_then(|row| row.current_work.clone()),
                    data: Some(serde_json::json!({
                        "agentId": resolved_agent_id,
                        "presence": row.as_ref().and_then(|row| row.presence.clone()),
                        "paused": row.as_ref().map(|row| row.paused).unwrap_or(false),
                        "member": member,
                    })),
                })
            }
            WsEvent::AgentRemoved { session_id, name } => {
                let resolved_agent_id = match &self.store {
                    Some(store) => {
                        let from_session = Sessions::new(store)
                            .find_by_session_id(session_id)
                            .await
                            .ok()
                            .flatten()
                            .and_then(|row| row.agent_id);
                        if from_session.is_some() {
                            from_session
                        } else {
                            AgentRuntimes::new(store)
                                .find_by_runtime_id(&session_id.0)
                                .await
                                .ok()
                                .flatten()
                                .map(|row| row.agent_id)
                        }
                    }
                    None => None,
                };
                Some(FleetStatusObservation {
                    lifecycle: "removed",
                    agent: name.clone(),
                    session_id: session_id.clone(),
                    current_work: None,
                    data: Some(serde_json::json!({
                        "removed": true,
                        "agentId": resolved_agent_id,
                        "sessionId": session_id.0,
                        "name": name,
                        "member": serde_json::Value::Null,
                    })),
                })
            }
            _ => None,
        }
    }

    async fn lifecycle_projection_effects(&self, event: &WsEvent) -> Vec<GatewayProjectionEffect> {
        let Some(store) = &self.store else {
            return Vec::new();
        };
        match event {
            WsEvent::AgentSpawned {
                session_id,
                name: _,
                agent_id,
            } => {
                let session = match Sessions::new(store).find_by_session_id(session_id).await {
                    Ok(Some(row)) if row.is_agent() => row,
                    Ok(Some(_)) | Ok(None) => return Vec::new(),
                    Err(error) => {
                        tracing::warn!(
                            target: "nexus::gateway_projection",
                            session_id = %session_id,
                            %error,
                            "failed to load lifecycle projection session kind"
                        );
                        return Vec::new();
                    }
                };
                let Some(agent_id) = agent_id.as_deref() else {
                    return Vec::new();
                };
                if session.agent_id.as_deref() != Some(agent_id) {
                    return Vec::new();
                }
                let agent = match Agents::new(store).find_by_id(agent_id).await {
                    Ok(Some(row)) => row,
                    Ok(None) => return Vec::new(),
                    Err(error) => {
                        tracing::warn!(
                            target: "nexus::gateway_projection",
                            agent_id,
                            %error,
                            "failed to load identity projection payload"
                        );
                        return Vec::new();
                    }
                };
                let access_grants =
                    match AgentAccessGrants::new(store).list_for_agent(agent_id).await {
                        Ok(rows) => rows
                            .into_iter()
                            .map(|row| {
                                serde_json::json!({
                                    "principalProject": row.principal_project,
                                    "principalName": row.principal_name,
                                    "principalSessionId": row.principal_session_id,
                                    "principalAgentId": row.principal_agent_id,
                                    "role": row.role,
                                })
                            })
                            .collect::<Vec<_>>(),
                        Err(error) => {
                            tracing::warn!(
                                target: "nexus::gateway_projection",
                                agent_id,
                                %error,
                                "failed to load identity access grants"
                            );
                            return Vec::new();
                        }
                    };
                // Native resurrection metadata enriches the descriptor when available, but it is
                // not part of the canonical agent/runtime ownership proof (compatibility stores
                // predating split authority may not expose this table at all).
                let capsule = IdentitySessions::new(store)
                    .find(&session_id.0)
                    .await
                    .ok()
                    .flatten();
                let runtime = match AgentRuntimes::new(store)
                    .find_by_runtime_id(&session_id.0)
                    .await
                {
                    Ok(Some(row)) if row.agent_id == agent_id => row,
                    Ok(Some(_)) | Ok(None) => return Vec::new(),
                    Err(error) => {
                        tracing::warn!(
                            target: "nexus::gateway_projection",
                            runtime_id = %session_id,
                            %error,
                            "failed to load runtime projection payload"
                        );
                        return Vec::new();
                    }
                };
                let canonical_name = agent.name.clone();
                let agent_metadata = agent
                    .metadata_json
                    .as_deref()
                    .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
                    .filter(|value| value.is_object())
                    .unwrap_or_else(|| serde_json::json!({}));
                let identity_payload = serde_json::json!({
                    "agentId": agent.agent_id,
                    "name": canonical_name,
                    "kind": session.kind,
                    "project": agent.project,
                    "defaultHarness": agent.default_harness,
                    "role": agent.role,
                    "tier": agent.tier,
                    "owner": agent.owner_name,
                    "ownerProject": agent.owner_project,
                    "ownerSessionId": agent.owner_session_id,
                    "ownerAgentId": agent.owner_agent_id,
                    "accessGrants": access_grants,
                    "disabledAt": agent.disabled_at,
                    "createdAt": agent.created_at,
                    "agentMetadata": agent_metadata,
                    "metadataRevision": agent.metadata_revision,
                });
                let mut runtime_payload = serde_json::json!({
                    "runtimeId": runtime.runtime_id,
                    "sessionId": session_id.0,
                    "agentId": runtime.agent_id,
                    "kind": session.kind,
                    "harness": runtime.harness,
                    "mode": capsule.as_ref().map(|row| row.mode.as_str()),
                    "backend": capsule.as_ref().and_then(|row| row.backend.as_deref()),
                    "cwd": runtime.cwd,
                    "transport": runtime.transport,
                    "presence": runtime.presence,
                    "active": runtime.active,
                    "startedAt": runtime.started_at,
                    "stoppedAt": runtime.stopped_at,
                    "nativeResumeKey": capsule
                        .as_ref()
                        .and_then(|row| row.native_resume_key.as_deref()),
                    "name": canonical_name,
                });
                // Supervision is a durable candidate observation, including
                // inactive/backoff/capped/disabled episodes. Native presence is
                // still owned solely by the exact runtime descriptor above.
                if let Some(report) = DaemonState::new(store)
                    .startup_revive_state()
                    .await
                    .ok()
                    .flatten()
                    .and_then(|plan| {
                        plan.candidates.into_iter().find(|candidate| {
                            candidate.runtime_id == session_id.0 && candidate.agent_id == agent_id
                        })
                    })
                    .and_then(|candidate| {
                        candidate.supervision.map(|supervision| supervision.report)
                    })
                {
                    runtime_payload["supervisionReport"] = serde_json::json!(report);
                }
                // The report and its durable revision come from the same exact-owner runtime
                // read above. Omit legacy absence; never expose the private observer token.
                if let Some(report) = runtime.model_report {
                    runtime_payload["modelReport"] = serde_json::json!(report);
                }
                vec![
                    lifecycle_effect(
                        "identity",
                        nexus_contracts::GatewayProjectionKind::IdentityUpserted,
                        identity_payload,
                    ),
                    lifecycle_effect(
                        "runtime",
                        nexus_contracts::GatewayProjectionKind::RuntimeUpserted,
                        runtime_payload,
                    ),
                ]
            }
            WsEvent::AgentStatus {
                session_id,
                presence,
                paused,
            } => {
                let session = match Sessions::new(store).find_by_session_id(session_id).await {
                    Ok(Some(row)) if row.is_agent() && row.agent_id.is_some() => row,
                    Ok(Some(_)) | Ok(None) | Err(_) => return Vec::new(),
                };
                let runtime = match AgentRuntimes::new(store)
                    .find_by_runtime_id(&session_id.0)
                    .await
                {
                    Ok(Some(row)) if Some(row.agent_id.as_str()) == session.agent_id.as_deref() => {
                        row
                    }
                    Ok(Some(_)) | Ok(None) | Err(_) => return Vec::new(),
                };
                vec![lifecycle_effect(
                    "presence",
                    nexus_contracts::GatewayProjectionKind::PresenceChanged,
                    serde_json::json!({
                        "runtimeId": runtime.runtime_id,
                        "presence": presence,
                        "paused": paused,
                    }),
                )]
            }
            WsEvent::AgentRemoved { session_id, name } => vec![lifecycle_effect(
                "runtime",
                nexus_contracts::GatewayProjectionKind::RuntimeStopped,
                serde_json::json!({
                    "runtimeId": session_id.0,
                    "name": name,
                    "stopped": true,
                }),
            )],
            _ => Vec::new(),
        }
    }

    async fn project_runtime_binding_inner<F, Fut>(
        &self,
        session: &nexus_contracts::SessionId,
        agent: &nexus_contracts::AgentId,
        mut after_read: F,
    ) where
        F: FnMut(usize) -> Fut,
        Fut: std::future::Future<Output = ()>,
    {
        // Reuse the exact canonical builder, but do not emit a duplicate spawn notification
        // or ephemeral fleet event. Missing/mismatched store authority yields no projection.
        let binding = WsEvent::AgentSpawned {
            session_id: session.clone(),
            name: None,
            agent_id: Some(agent.0.clone()),
        };
        let _serial = self.projection_serial.lock().await;
        for attempt in 0..MAX_PROJECTION_REREAD_ATTEMPTS {
            let pre_gen = self.projection_cache.lock().unwrap().invalidation_gen;
            let effects = self.lifecycle_projection_effects(&binding).await;
            if effects.is_empty() {
                return;
            }
            after_read(attempt).await;
            let mut cache = self.projection_cache.lock().unwrap();
            if cache.invalidation_gen != pre_gen {
                continue;
            }
            cache.sync_epoch(self.gateway_stream.as_ref());
            for effect in effects {
                let should_emit = match effect.kind {
                    GatewayProjectionKind::IdentityUpserted => {
                        let key = effect
                            .payload
                            .get("agentId")
                            .and_then(|v| v.as_str())
                            .unwrap_or(agent.0.as_str());
                        if cache.identities.get(key) == Some(&effect.payload) {
                            false
                        } else {
                            cache
                                .identities
                                .insert(key.to_string(), effect.payload.clone());
                            true
                        }
                    }
                    GatewayProjectionKind::RuntimeUpserted => {
                        let key = effect
                            .payload
                            .get("runtimeId")
                            .and_then(|v| v.as_str())
                            .unwrap_or(session.0.as_str());
                        if cache.runtimes.get(key) == Some(&effect.payload) {
                            false
                        } else {
                            cache
                                .runtimes
                                .insert(key.to_string(), effect.payload.clone());
                            true
                        }
                    }
                    _ => true,
                };
                if should_emit {
                    self.publish_projection_effect(effect);
                }
            }
            return;
        }
        tracing::warn!(
            target: "nexus::gateway_projection",
            session_id = %session,
            agent_id = %agent,
            attempts = MAX_PROJECTION_REREAD_ATTEMPTS,
            "aborted runtime binding projection after concurrent invalidations persisted across bounded rereads"
        );
    }

    #[cfg(feature = "test-support")]
    #[doc(hidden)]
    pub async fn project_runtime_binding_with_hook<F, Fut>(
        &self,
        session: &nexus_contracts::SessionId,
        agent: &nexus_contracts::AgentId,
        after_read: F,
    ) where
        F: FnMut(usize) -> Fut,
        Fut: std::future::Future<Output = ()>,
    {
        self.project_runtime_binding_inner(session, agent, after_read)
            .await;
    }
}

fn lifecycle_effect(
    prefix: &str,
    kind: nexus_contracts::GatewayProjectionKind,
    payload: serde_json::Value,
) -> GatewayProjectionEffect {
    let canonical = serde_json::to_vec(&payload).unwrap_or_default();
    let digest = Sha256::digest(canonical);
    GatewayProjectionEffect {
        // Repeating a previously-seen state is still a new committed lifecycle fact. A payload
        // digest alone would suppress transitions such as grant -> revoke back to an empty ACL.
        event_id: format!("{prefix}:{}:{digest:x}", Uuid::new_v4().simple()),
        occurred_at: nexus_common::now(),
        kind,
        payload,
    }
}

#[async_trait]
impl EventSink for WsSink {
    async fn project_runtime_binding(
        &self,
        session: &nexus_contracts::SessionId,
        agent: &nexus_contracts::AgentId,
    ) {
        self.project_runtime_binding_inner(session, agent, |_| std::future::ready(()))
            .await;
    }

    async fn resync_runtime_binding(
        &self,
        session: &nexus_contracts::SessionId,
        agent: &nexus_contracts::AgentId,
    ) {
        // Same canonical builder and store validation as a binding refresh, but never suppressed
        // by the already-projected cache: the Gateway lost the earlier descriptor (T-1004). The
        // resync id lets the bounded backlog defer it rather than evict a retained event.
        let binding = WsEvent::AgentSpawned {
            session_id: session.clone(),
            name: None,
            agent_id: Some(agent.0.clone()),
        };
        let _serial = self.projection_serial.lock().await;
        for mut effect in self.lifecycle_projection_effects(&binding).await {
            if effect.kind != GatewayProjectionKind::RuntimeUpserted {
                continue;
            }
            effect.event_id = format!(
                "{}{}",
                crate::daemon::gateway_projection_backlog::RESYNC_EVENT_PREFIX,
                effect.event_id
            );
            self.project(effect).await;
        }
    }

    async fn project(&self, effect: GatewayProjectionEffect) {
        let mut cache = self.projection_cache.lock().unwrap();
        cache.sync_epoch(self.gateway_stream.as_ref());
        cache.invalidate(&effect);
        cache.invalidation_gen = cache.invalidation_gen.wrapping_add(1);
        self.publish_projection_effect(effect);
    }

    async fn emit(&self, event: WsEvent) {
        // CHILD STREAMS → BOUNDED LANE: a harness-attributed native child update never touches
        // the parent's stream lane, the gateway projection, the materializer or the archive. It
        // is appended to the volatile child lane under the current boot epoch, then broadcast
        // like any other event. Refusals and store failures are logged, never redirected.
        if let (
            Some(store),
            WsEvent::ChildAgentUpdate {
                session_id,
                child,
                kind,
                source_ref,
                data,
            },
        ) = (&self.store, &event)
        {
            let kind_str = serde_json::to_value(kind)
                .ok()
                .and_then(|v| v.as_str().map(str::to_string))
                .unwrap_or_default();
            match self.captured_boot_epoch(store).await {
                None => {
                    tracing::warn!(
                        target: "nexus::child_streams",
                        session = %session_id, harness = %child.harness, root = %child.root,
                        "child stream update not recorded: boot epoch unavailable (live broadcast still sent)"
                    );
                }
                Some(epoch) => match ChildStreamEvents::new(store)
                    .append(
                        session_id,
                        &epoch,
                        child,
                        &kind_str,
                        source_ref,
                        &data.to_string(),
                        &self.child_stream_bounds,
                    )
                    .await
                {
                    Ok(AppendOutcome::Stored(_)) => {}
                    Ok(AppendOutcome::Refused(by)) => {
                        tracing::warn!(
                            target: "nexus::child_streams",
                            session = %session_id, harness = %child.harness, root = %child.root,
                            locator = %child.locator, refused_by = ?by,
                            "child stream update refused by a lane bound (live broadcast still sent)"
                        );
                    }
                    Err(e) => {
                        tracing::warn!(
                            target: "nexus::child_streams",
                            session = %session_id, error = %e,
                            "failed to buffer child_agent.update in mem.child_stream_events (live broadcast still sent)"
                        );
                    }
                },
            }
        }
        // STREAM → STORE: append every `agent.update` to the volatile stream lane, then fold a
        // finalized turn into `/agent` history at `turn_end`. Failures are logged but do not block
        // live delivery.
        if let (
            Some(store),
            WsEvent::AgentUpdate {
                session_id,
                kind,
                data,
            },
        ) = (&self.store, &event)
        {
            if let Some(gateway_stream) = &self.gateway_stream {
                gateway_stream
                    .observe_agent_output(store, session_id, *kind, data)
                    .await;
            }
            let kind_str = serde_json::to_value(kind)
                .ok()
                .and_then(|v| v.as_str().map(str::to_string))
                .unwrap_or_default();
            warn_if_missing_producer_id(session_id, *kind, data);
            match nexus_store::repos::StreamEvents::new(store)
                .append(session_id, &kind_str, &data.to_string())
                .await
            {
                Ok(stream_event_id) => {
                    if let Some(gateway_stream) = &self.gateway_stream {
                        gateway_stream.publish_agent_update(
                            session_id,
                            stream_event_id,
                            *kind,
                            data.clone(),
                        );
                    }
                    if !store.has_split_authority() {
                        if let Err(e) =
                            crate::daemon::agent_session_materializer::materialize_agent_update(
                                store,
                                session_id,
                                stream_event_id,
                                *kind,
                                data,
                            )
                            .await
                        {
                            tracing::warn!(
                                target: "nexus::agent_session_materializer",
                                session = %session_id, stream_event_id, error = %e,
                                "failed to materialize agent.update (live broadcast still sent)"
                            );
                        }
                    }
                }
                Err(e) => {
                    tracing::warn!(
                        target: "nexus::stream_events",
                        session = %session_id, error = %e,
                        "failed to buffer agent.update in mem.stream_events (live broadcast still sent)"
                    );
                }
            }
            if *kind == nexus_contracts::AgentUpdateKind::TurnEnd && !store.has_split_authority() {
                let store = store.clone();
                let session_id = session_id.clone();
                tokio::spawn(async move {
                    if let Err(error) =
                        archive_codex_once(store, &session_id, Some("Stop".to_string())).await
                    {
                        tracing::warn!(
                            target: "nexus::transcript_archive",
                            session = %session_id,
                            error = %error,
                            "Codex rollout archive lifecycle pass failed"
                        );
                    }
                });
            }
        }
        let lifecycle_projection_effects = self.lifecycle_projection_effects(&event).await;
        let lifecycle_projection_ready = !matches!(
            event,
            WsEvent::AgentSpawned { .. }
                | WsEvent::AgentStatus { .. }
                | WsEvent::AgentRemoved { .. }
        ) || !lifecycle_projection_effects.is_empty();
        // FLEET STATUS → GATEWAY PUSH: presence/spawn/remove changes also ride the ephemeral
        // `sys.fleet.status` push topic so the web console gets realtime agent status without
        // polling (frontend spec §3.4 — WS-driven presence). In-memory only; the durable
        // `sys.agent.lifecycle` rows remain the record.
        if lifecycle_projection_ready {
            if let Some(gateway_stream) = &self.gateway_stream {
                if let Some(observation) = self.fleet_status_observation(&event).await {
                    gateway_stream.publish_fleet_status(observation);
                }
            }
        }
        // Keep the established fleet-status frame first for existing realtime consumers, then
        // append the durable Gateway projection derived from the same committed lifecycle fact.
        for effect in lifecycle_projection_effects {
            self.project(effect).await;
        }
        // Broadcast is best-effort: a send with zero live receivers is not an error.
        let _ = self.tx.send(WsSink::to_notification(&event));
    }
}

fn has_non_empty_str(data: &serde_json::Value, keys: &[&str]) -> bool {
    keys.iter().any(|key| {
        data.get(*key)
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .is_some_and(|s| !s.is_empty())
    })
}

fn warn_if_missing_producer_id(
    session_id: &nexus_contracts::SessionId,
    kind: nexus_contracts::AgentUpdateKind,
    data: &serde_json::Value,
) {
    use nexus_contracts::AgentUpdateKind;
    let missing = match kind {
        AgentUpdateKind::Text => !has_non_empty_str(data, &["itemId", "item_id"]),
        AgentUpdateKind::Thinking => {
            data.get("status").and_then(serde_json::Value::as_str) != Some("compaction")
                && !has_non_empty_str(data, &["itemId", "item_id"])
        }
        AgentUpdateKind::UserInput => {
            !has_non_empty_str(data, &["clientMessageId", "client_message_id"])
        }
        AgentUpdateKind::ToolCall => !has_non_empty_str(data, &["id", "toolCallId"]),
        _ => false,
    };
    if missing {
        tracing::warn!(
            target: "nexus::message_identity",
            session_id = %session_id,
            kind = ?kind,
            "renderable agent.update entered WsSink without a producer-stamped stable ID"
        );
    }
}
