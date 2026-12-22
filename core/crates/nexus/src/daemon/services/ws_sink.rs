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
    /// Edge-triggered per-session presence cache so turn-activity `AgentUpdate`s only write
    /// `Online <-> Busy` transitions once per turn boundary (T-1545).
    turn_presence_cache: Arc<Mutex<HashMap<String, nexus_contracts::Presence>>>,
    /// Shared per-runtime foreground-turn activity state (T-1184). Separate from background
    /// work so `TurnEnd` keeps `Presence::Busy` while background work is live and Lens can
    /// distinguish active foreground turns from background-only work.
    foreground_turn_active: Arc<Mutex<HashMap<String, bool>>>,
    /// Optional shared runtime subagent / background-work registry consulted on turn boundaries
    /// and background-work transitions (T-1184).
    subagents: Arc<Mutex<Option<Arc<crate::daemon::subagents::RuntimeSubagentRegistry>>>>,
    /// Optional shared activity-based liveness tracker fed by stream updates and turn ends (T-1147).
    activity_liveness:
        Arc<Mutex<Option<Arc<crate::daemon::activity_liveness::ActivityLivenessTracker>>>>,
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
            turn_presence_cache: Arc::new(Mutex::new(HashMap::new())),
            foreground_turn_active: Arc::new(Mutex::new(HashMap::new())),
            subagents: Arc::new(Mutex::new(None)),
            activity_liveness: Arc::new(Mutex::new(None)),
        }
    }

    /// Attach the shared runtime subagent / background-work registry across all clones of this
    /// sink so presence transitions obey the shared idleness rule (T-1184).
    pub fn attach_subagents(
        &self,
        registry: Arc<crate::daemon::subagents::RuntimeSubagentRegistry>,
    ) {
        if let Ok(mut slot) = self.subagents.lock() {
            *slot = Some(registry);
        }
    }

    /// Attach the shared activity-based liveness tracker across all clones of this sink (T-1147).
    pub fn attach_activity_liveness(
        &self,
        tracker: Arc<crate::daemon::activity_liveness::ActivityLivenessTracker>,
    ) {
        if let Ok(mut slot) = self.activity_liveness.lock() {
            *slot = Some(tracker);
        }
    }

    /// Current foreground-turn activity state observed by this sink for `runtime_id` (T-1184).
    pub fn is_foreground_turn_active(&self, runtime_id: &str) -> Option<bool> {
        self.foreground_turn_active
            .lock()
            .ok()
            .and_then(|map| map.get(runtime_id).copied())
    }

    /// Build a lightweight read-only probe for `IdentityAdminService` to project `turnActive`.
    pub fn turn_active_probe(&self) -> Arc<dyn Fn(&str) -> Option<bool> + Send + Sync> {
        let map = self.foreground_turn_active.clone();
        Arc::new(move |runtime_id: &str| map.lock().ok().and_then(|m| m.get(runtime_id).copied()))
    }

    fn has_live_background_work(&self, runtime_id: &str) -> bool {
        self.subagents
            .lock()
            .ok()
            .and_then(|slot| slot.clone())
            .is_some_and(|reg| reg.has_live_for_runtime(runtime_id))
    }

    /// Reconcile presence for `runtime_id` after background work starts or finishes (T-1184).
    pub async fn sync_background_work_presence(&self, runtime_id: &str, has_live_bg: bool) {
        let Some(store) = self.store.as_ref() else {
            return;
        };
        let session_id = nexus_contracts::SessionId(runtime_id.to_string());
        let turn_active = if let Ok(mut active_map) = self.foreground_turn_active.lock() {
            if active_map.len() >= 1024 {
                active_map.clear();
            }
            *active_map.entry(runtime_id.to_string()).or_insert(false)
        } else {
            false
        };
        let target = crate::daemon::idle::effective_presence_for_activity(turn_active, has_live_bg);
        if let Some(status_event) = self.sync_turn_presence(store, &session_id, target).await {
            let status_effects = self.lifecycle_projection_effects(&status_event).await;
            for effect in status_effects {
                self.project(effect).await;
            }
            let _ = self.tx.send(WsSink::to_notification(&status_event));
        }
    }

    /// Non-blocking wrapper invoked from synchronous registry mutation hooks (T-1184).
    pub fn spawn_sync_background_work_presence(&self, runtime_id: String, has_live_bg: bool) {
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let sink = self.clone();
            handle.spawn(async move {
                sink.sync_background_work_presence(&runtime_id, has_live_bg)
                    .await;
            });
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

    /// Edge-triggered `Online <-> Busy` presence synchronization driven by authoritative
    /// `WsEvent::AgentUpdate` turn boundaries (T-1545). Never resurrects `Offline`,
    /// `NeedsSetup`, or `NotResponding` sessions.
    async fn sync_turn_presence(
        &self,
        store: &Store,
        session_id: &nexus_contracts::SessionId,
        target: nexus_contracts::Presence,
    ) -> Option<WsEvent> {
        use nexus_contracts::Presence;

        {
            if let Ok(cache) = self.turn_presence_cache.lock() {
                if cache.get(&session_id.0).copied() == Some(target) {
                    return None;
                }
            }
        }
        let session = match Sessions::new(store).find_by_session_id(session_id).await {
            Ok(Some(row)) => row,
            _ => return None,
        };
        if !session.is_agent() {
            return None;
        }
        let current_presence = session.presence.as_deref();
        let should_transition = matches!(
            (current_presence, target),
            (Some("online"), Presence::Busy) | (Some("busy"), Presence::Online)
        );
        if !should_transition {
            if let Ok(mut cache) = self.turn_presence_cache.lock() {
                if cache.len() >= 1024 {
                    cache.clear();
                }
                let parsed = match current_presence {
                    Some("online") => Some(Presence::Online),
                    Some("busy") => Some(Presence::Busy),
                    Some("offline") => Some(Presence::Offline),
                    Some("needs_setup") => Some(Presence::NeedsSetup),
                    Some("not_responding") => Some(Presence::NotResponding),
                    Some("quota_exhausted") => Some(Presence::QuotaExhausted),
                    _ => None,
                };
                if let Some(parsed) = parsed {
                    cache.insert(session_id.0.clone(), parsed);
                }
            }
            return None;
        }
        if let Err(err) = Sessions::new(store).set_presence(session_id, target).await {
            tracing::warn!(
                target: "nexus::presence",
                session = %session_id,
                ?target,
                error = %err,
                "failed to persist turn-driven presence transition"
            );
            return None;
        }
        let _ = AgentRuntimes::new(store)
            .set_presence(&session_id.0, target)
            .await;
        if let Ok(mut cache) = self.turn_presence_cache.lock() {
            if cache.len() >= 1024 {
                cache.clear();
            }
            cache.insert(session_id.0.clone(), target);
        }
        Some(WsEvent::AgentStatus {
            session_id: session_id.clone(),
            presence: target,
            paused: session.paused,
        })
    }

    /// Synchronize activity-based `Online <-> Busy` presence through `WsSink`'s edge-triggered
    /// `turn_presence_cache` and emit `WsEvent::AgentStatus` when a transition occurs (T-1147).
    /// Never overwrites `Offline`, `NeedsSetup`, or `NotResponding`.
    pub async fn sync_activity_presence(
        &self,
        store: &Store,
        session_id: &nexus_contracts::SessionId,
        target: nexus_contracts::Presence,
    ) -> bool {
        if let Ok(mut cache) = self.turn_presence_cache.lock() {
            cache.remove(&session_id.0);
        }
        if let Some(status_event) = self.sync_turn_presence(store, session_id, target).await {
            self.emit(status_event).await;
            true
        } else {
            false
        }
    }

    /// Record transcript activity directly into the attached `ActivityLivenessTracker` (T-1147).
    pub fn record_transcript_activity(&self, session_id: &str) {
        if let Ok(slot) = self.activity_liveness.lock() {
            if let Some(tracker) = slot.as_ref() {
                tracker.record_transcript_or_hook_activity(session_id, nexus_common::now());
            }
        }
    }

    /// Reconcile foreground turn state and presence when Nexus confirms a turn ended or is
    /// verified idle (e.g. after Stop / cancel, T-1744).
    ///
    /// - If this sink still considers the foreground turn active (no `TurnEnd` was emitted yet),
    ///   emits a definite `AgentUpdateKind::TurnEnd` (`{"status": status}`) so downstream AG-UI
    ///   streams (`RUN_FINISHED`) and presence sync settle together.
    /// - Otherwise, still reconciles `Presence::Busy -> Presence::Online` (preserving
    ///   `Presence::Busy` with `turnActive: false` while live background work runs, T-1184) so
    ///   stale `busy` presence never strands Lens on "Working".
    pub async fn confirm_foreground_turn_idle(
        &self,
        session_id: &nexus_contracts::SessionId,
        status: Option<&str>,
    ) {
        let was_active = self
            .foreground_turn_active
            .lock()
            .ok()
            .and_then(|map| map.get(&session_id.0).copied())
            == Some(true);
        if was_active {
            self.emit(WsEvent::AgentUpdate {
                session_id: session_id.clone(),
                kind: nexus_contracts::AgentUpdateKind::TurnEnd,
                data: serde_json::json!({
                    "status": status.unwrap_or("interrupted"),
                }),
            })
            .await;
            return;
        }
        if let Ok(mut active_map) = self.foreground_turn_active.lock() {
            if active_map.len() >= 1024 {
                active_map.clear();
            }
            active_map.insert(session_id.0.clone(), false);
        }
        let Some(store) = &self.store else {
            return;
        };
        if let Ok(slot) = self.activity_liveness.lock() {
            if let Some(tracker) = slot.as_ref() {
                tracker.record_turn_ended(&session_id.0, nexus_common::now());
            }
        }
        let has_bg = self.has_live_background_work(&session_id.0);
        let effective_target =
            crate::daemon::idle::effective_presence_for_activity(false, has_bg);
        if effective_target == nexus_contracts::Presence::Online {
            if let Ok(mut cache) = self.turn_presence_cache.lock() {
                cache.remove(&session_id.0);
            }
        }
        let mut status_event = self
            .sync_turn_presence(store, session_id, effective_target)
            .await;
        if status_event.is_none() && has_bg && effective_target == nexus_contracts::Presence::Busy {
            if let Ok(Some(session)) = Sessions::new(store).find_by_session_id(session_id).await {
                if session.is_agent() && session.presence.as_deref() == Some("busy") {
                    status_event = Some(WsEvent::AgentStatus {
                        session_id: session_id.clone(),
                        presence: nexus_contracts::Presence::Busy,
                        paused: session.paused,
                    });
                }
            }
        }
        if let Some(status_event) = status_event {
            let status_effects = self.lifecycle_projection_effects(&status_event).await;
            for effect in status_effects {
                self.project(effect).await;
            }
            if let Err(err) = self.tx.send(WsSink::to_notification(&status_event)) {
                tracing::debug!(
                    session = %session_id,
                    error = %err,
                    "no live broadcast subscribers for confirmed-idle AgentStatus"
                );
            }
        }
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

    pub fn publish_notification(&self, notification: Notification) {
        let _ = self.tx.send(notification);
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
                let nexus_home_for_sanitize = store
                    .persistent_db_path()
                    .and_then(|p| p.parent().map(std::path::Path::to_path_buf))
                    .unwrap_or_else(nexus_common::resolve_nexus_home);
                let projected_cwd = crate::daemon::workspace_cwd::sanitize_projected_cwd(
                    runtime.cwd.as_deref(),
                    &nexus_home_for_sanitize,
                );
                let mut runtime_payload = serde_json::json!({
                    "runtimeId": runtime.runtime_id,
                    "sessionId": session_id.0,
                    "agentId": runtime.agent_id,
                    "kind": session.kind,
                    "harness": runtime.harness,
                    "mode": capsule.as_ref().map(|row| row.mode.as_str()),
                    "backend": capsule.as_ref().and_then(|row| row.backend.as_deref()),
                    "cwd": projected_cwd,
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
                if let Some(turn_active) = self.is_foreground_turn_active(&session_id.0) {
                    runtime_payload["turnActive"] = serde_json::json!(turn_active);
                }
                let presence_allows_login = runtime
                    .presence
                    .as_deref()
                    .map(|p| !matches!(p.to_ascii_lowercase().as_str(), "stopped" | "offline" | "stale"))
                    .unwrap_or(true);
                let observed_login =
                    if runtime.active && runtime.stopped_at.is_none() && presence_allows_login {
                        runtime
                            .account_login_handle
                            .as_deref()
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                    } else {
                        None
                    };
                runtime_payload["accountLoginHandle"] = match observed_login {
                    Some(handle) => serde_json::json!(handle),
                    None => serde_json::Value::Null,
                };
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
                    Ok(Some(_)) | Ok(None) => return Vec::new(),
                    Err(error) => {
                        tracing::warn!(
                            event = "store.error",
                            session_id = %session_id.0,
                            %error,
                            "ws_sink failed to load session for AgentStatus projection"
                        );
                        return Vec::new();
                    }
                };
                let runtime = match AgentRuntimes::new(store)
                    .find_by_runtime_id(&session_id.0)
                    .await
                {
                    Ok(Some(row)) if Some(row.agent_id.as_str()) == session.agent_id.as_deref() => {
                        row
                    }
                    Ok(Some(_)) | Ok(None) => return Vec::new(),
                    Err(error) => {
                        tracing::warn!(
                            event = "store.error",
                            session_id = %session_id.0,
                            %error,
                            "ws_sink failed to load runtime for AgentStatus projection"
                        );
                        return Vec::new();
                    }
                };
                let mut payload = serde_json::json!({
                    "runtimeId": runtime.runtime_id,
                    "presence": presence,
                    "paused": paused,
                });
                if let Some(turn_active) = self.is_foreground_turn_active(&session_id.0) {
                    payload["turnActive"] = serde_json::json!(turn_active);
                }
                vec![lifecycle_effect(
                    "presence",
                    nexus_contracts::GatewayProjectionKind::PresenceChanged,
                    payload,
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
        // Reuse the exact canonical builder without emitting a duplicate spawn notification.
        // Missing/mismatched store authority yields no projection.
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
        if let WsEvent::AgentStatus {
            session_id,
            presence,
            ..
        } = &event
        {
            if let Ok(mut cache) = self.turn_presence_cache.lock() {
                if cache.len() >= 1024 {
                    cache.clear();
                }
                cache.insert(session_id.0.clone(), *presence);
            }
            if *presence == nexus_contracts::Presence::Offline {
                if let Ok(slot) = self.activity_liveness.lock() {
                    if let Some(tracker) = slot.as_ref() {
                        tracker.clear_session(&session_id.0);
                    }
                }
            }
        }
        let mut derived_status_event: Option<WsEvent> = None;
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
            if let Ok(slot) = self.activity_liveness.lock() {
                if let Some(tracker) = slot.as_ref() {
                    let now_ms = nexus_common::now();
                    match *kind {
                        nexus_contracts::AgentUpdateKind::ToolCall => {
                            let tool_id = data
                                .get("toolCallId")
                                .or_else(|| data.get("tool_call_id"))
                                .or_else(|| data.get("id"))
                                .and_then(|v| v.as_str());
                            let completed = matches!(
                                data.get("status").and_then(|v| v.as_str()),
                                Some("completed" | "failed" | "error" | "done")
                            );
                            if completed {
                                tracker.record_tool_call_finished(&session_id.0, tool_id, now_ms);
                            } else {
                                tracker.record_tool_call_started(&session_id.0, tool_id, now_ms);
                            }
                            // T-1864: any tool call or command execution update proves live turn
                            // activity for Codex/Claude/agy ACP and keeps presence busy until TurnEnd.
                            tracker.record_acp_turn_activity(&session_id.0, now_ms);
                        }
                        nexus_contracts::AgentUpdateKind::Text
                        | nexus_contracts::AgentUpdateKind::Thinking
                        | nexus_contracts::AgentUpdateKind::Plan
                        | nexus_contracts::AgentUpdateKind::UserInput => {
                            tracker.record_acp_turn_activity(&session_id.0, now_ms);
                        }
                        nexus_contracts::AgentUpdateKind::Compaction
                            if data.get("phase").and_then(|v| v.as_str()) == Some("started") =>
                        {
                            tracker.record_acp_turn_activity(&session_id.0, now_ms);
                        }
                        nexus_contracts::AgentUpdateKind::TurnEnd => {
                            tracker.record_turn_ended(&session_id.0, now_ms);
                        }
                        nexus_contracts::AgentUpdateKind::DeliveryStatus
                            if data.get("kind").and_then(|v| v.as_str()) == Some("turn_error") =>
                        {
                            tracker.record_turn_ended(&session_id.0, now_ms);
                        }
                        _ => {}
                    }
                }
            }
            if let Some(turn_target) = turn_presence_for_agent_update(*kind, data) {
                let turn_active = matches!(turn_target, nexus_contracts::Presence::Busy);
                let prev_turn_active = if let Ok(mut active_map) = self.foreground_turn_active.lock()
                {
                    if active_map.len() >= 1024 {
                        active_map.clear();
                    }
                    active_map.insert(session_id.0.clone(), turn_active)
                } else {
                    None
                };
                let turn_active_changed = prev_turn_active != Some(turn_active);
                let has_bg = self.has_live_background_work(&session_id.0);
                let effective_target =
                    crate::daemon::idle::effective_presence_for_activity(turn_active, has_bg);
                if effective_target == nexus_contracts::Presence::Online {
                    if let Ok(mut cache) = self.turn_presence_cache.lock() {
                        cache.remove(&session_id.0);
                    }
                }
                derived_status_event = self
                    .sync_turn_presence(store, session_id, effective_target)
                    .await;
                if derived_status_event.is_none()
                    && turn_active_changed
                    && effective_target == nexus_contracts::Presence::Busy
                {
                    if let Ok(Some(session)) =
                        Sessions::new(store).find_by_session_id(session_id).await
                    {
                        if session.is_agent() && session.presence.as_deref() == Some("busy") {
                            derived_status_event = Some(WsEvent::AgentStatus {
                                session_id: session_id.clone(),
                                presence: nexus_contracts::Presence::Busy,
                                paused: session.paused,
                            });
                        }
                    }
                }
            }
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
            let event_created_at = extract_agent_update_created_at_ms(data)
                .unwrap_or_else(nexus_common::now);
            let mut stamped_data = data.clone();
            if matches!(
                *kind,
                nexus_contracts::AgentUpdateKind::Text
                    | nexus_contracts::AgentUpdateKind::Thinking
                    | nexus_contracts::AgentUpdateKind::ToolCall
                    | nexus_contracts::AgentUpdateKind::UserInput
                    | nexus_contracts::AgentUpdateKind::Plan
                    | nexus_contracts::AgentUpdateKind::Compaction
                    | nexus_contracts::AgentUpdateKind::DeliveryStatus
            ) && extract_agent_update_created_at_ms(&stamped_data).is_none()
            {
                if let Some(obj) = stamped_data.as_object_mut() {
                    obj.insert(
                        "createdAt".to_string(),
                        serde_json::Value::Number(event_created_at.into()),
                    );
                }
            }
            match nexus_store::repos::StreamEvents::new(store)
                .append_at(
                    session_id,
                    &kind_str,
                    &stamped_data.to_string(),
                    event_created_at,
                )
                .await
            {
                Ok(stream_event_id) => {
                    if let Some(gateway_stream) = &self.gateway_stream {
                        gateway_stream.publish_agent_update(
                            session_id,
                            stream_event_id,
                            *kind,
                            stamped_data,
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
        // Presence and lifecycle facts are projected once. Gateway publishes the
        // current visible values through the same ephemeral bus as other status.
        for effect in lifecycle_projection_effects {
            self.project(effect).await;
        }
        // Broadcast is best-effort: a send with zero live receivers is not an error.
        let _ = self.tx.send(WsSink::to_notification(&event));
        if let Some(status_event) = derived_status_event {
            let status_effects = self.lifecycle_projection_effects(&status_event).await;
            for effect in status_effects {
                self.project(effect).await;
            }
            let _ = self.tx.send(WsSink::to_notification(&status_event));
        }
    }
}

fn turn_presence_for_agent_update(
    kind: nexus_contracts::AgentUpdateKind,
    data: &serde_json::Value,
) -> Option<nexus_contracts::Presence> {
    use nexus_contracts::{AgentUpdateKind, Presence};
    match kind {
        AgentUpdateKind::UserInput
        | AgentUpdateKind::Text
        | AgentUpdateKind::Thinking
        | AgentUpdateKind::ToolCall
        | AgentUpdateKind::Plan => Some(Presence::Busy),
        AgentUpdateKind::TurnEnd => Some(Presence::Online),
        AgentUpdateKind::DeliveryStatus
            if data.get("kind").and_then(serde_json::Value::as_str) == Some("turn_error") =>
        {
            Some(Presence::Online)
        }
        _ => None,
    }
}

fn extract_agent_update_created_at_ms(data: &serde_json::Value) -> Option<i64> {
    let raw = data
        .get("createdAt")
        .or_else(|| data.get("created_at"))
        .or_else(|| data.get("timestamp"))
        .or_else(|| data.get("when"))?;
    raw.as_i64()
        .or_else(|| raw.as_u64().and_then(|u| i64::try_from(u).ok()))
        .filter(|&ms| ms > 0)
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
