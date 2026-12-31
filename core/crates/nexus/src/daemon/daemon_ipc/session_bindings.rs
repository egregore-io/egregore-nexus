//! T-1333 Core Seams 2, 3 & 4 daemon IPC handlers:
//! - `session_binding.set`
//! - `session_binding.detach`
//! - `session_binding.archive`
//! - `session_binding.update_auth`
//! - `session_binding.get`
//! - `events.lifecycle.since`
//!
//! All mutating `session_binding.*` verbs and lifecycle cursor reads are strictly restricted to
//! local operator / authorized local module peer auth (`is_local_operator` with local locality and
//! no agent identity). No agent session — even `privileged` (`Tier::Admin`) — may invoke them.

use std::path::Path;

use super::*;
use nexus_store::repos::{
    load_pinned_operator_public_key_in_dir, DeliveryObligations, DeveloperEvents, SessionBindingRow,
    SessionBindingStatus, SessionBindings, SignedTierPayload, UpdateSessionBindingAuth,
    AGENT_LIFECYCLE_TOPIC,
};

use crate::cli::plugin_registry::operator_public_key_dir;

pub(super) fn is_session_binding_method(method: &str) -> bool {
    matches!(
        method,
        "session_binding.set"
            | "local.sessionBinding.set"
            | "session_binding.detach"
            | "local.sessionBinding.detach"
            | "session_binding.archive"
            | "local.sessionBinding.archive"
            | "session_binding.unarchive"
            | "local.sessionBinding.unarchive"
            | "session_binding.update_auth"
            | "local.sessionBinding.updateAuth"
            | "session_binding.get"
            | "local.sessionBinding.get"
            | "events.lifecycle.since"
            | "local.events.lifecycle.since"
    )
}

// Always acquire carrier first, then its immutable runtime alias. No reverse links.
async fn change_identity(
    state: &AppState, id: &str, requested: Option<&str>,
) -> Result<(tokio::sync::OwnedRwLockWriteGuard<()>, Option<tokio::sync::OwnedRwLockWriteGuard<()>>, Option<String>), ContractError> {
    let invalid = || ContractError {
        code: codes::INVALID_PARAMS,
        message: "Invalid or conflicting runtime identity".into(),
    };
    if id.trim() != id { return Err(invalid()); }
    let carrier = state.identity_dispatch.gate(id).write_owned().await;
    let stored = SessionBindings::new(&state.store).core_id(id).await.map_err(|e| e.to_contract_error())?;
    if requested.is_some() && stored.is_some() && requested != stored.as_deref() {
        return Err(invalid());
    }
    let core = stored.or_else(|| requested.map(str::to_owned));
    let runtime = match core.as_deref() {
        Some(other) if other != id => {
            if !id.starts_with("agt_") || !other.starts_with("a_") || other.trim() != other {
                return Err(invalid());
            }
            Some(state.identity_dispatch.gate(other).write_owned().await)
        }
        _ => None,
    };
    Ok((carrier, runtime, core))
}

fn is_strict_local_operator(caller: Option<&DaemonIpcCaller>) -> bool {
    caller.is_some_and(|c| {
        is_local_operator(c) && c.locality == Locality::Local && c.agent_id.is_none()
    })
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SetBindingRequest {
    agent_id: String,
    session_id: String,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct DetachBindingRequest {
    agent_id: String,
    session_id: String,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct AgentIdRequest {
    agent_id: String,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct IdentityTarget {
    agent_id: String,
    core_agent_id: Option<String>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct UpdateAuthRequest {
    core_agent_id: Option<String>,
    agent_id: String,
    #[serde(default)]
    key_id: Option<String>,
    #[serde(default)]
    public_key: Option<String>,
    #[serde(default)]
    revoked_key_ids: Vec<String>,
    signed_tier: SignedTierPayload,
}

#[derive(serde::Deserialize, Default)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct LifecycleSinceRequest {
    #[serde(default)]
    after_seq: i64,
    #[serde(default)]
    limit: Option<usize>,
}

pub(super) async fn handle_query(
    state: &AppState,
    request_id: String,
    caller: Option<DaemonIpcCaller>,
    method: &str,
    params: Value,
) -> DaemonIpcResponse {
    match method {
        "session_binding.set" | "local.sessionBinding.set" => {
            if !is_strict_local_operator(caller.as_ref()) {
                return failure(
                    request_id,
                    codes::FORBIDDEN,
                    format!("{method} requires strict local operator authority"),
                );
            }
            let req: SetBindingRequest = match serde_json::from_value(params) {
                Ok(req) => req,
                Err(error) => {
                    return failure(
                        request_id,
                        codes::INVALID_PARAMS,
                        format!("invalid {method} params: {error}"),
                    );
                }
            };
            let binding = match SessionBindings::new(&state.store)
                .set(&req.agent_id, &req.session_id, now())
                .await
            {
                Ok(binding) => binding,
                Err(error) => return store_failure(request_id, error.to_contract_error()),
            };
            let woken_count = match state
                .wake_pending_obligations_for_agent(
                    &binding.agent_id,
                    &SessionId(req.session_id.clone()),
                )
                .await
            {
                Ok(count) => count,
                Err(error) => {
                    tracing::warn!(
                        target: "nexus::delivery",
                        agent_id = %binding.agent_id,
                        session_id = %req.session_id,
                        %error,
                        "session_binding.set committed but immediate delivery wake failed"
                    );
                    0
                }
            };
            let enriched = enrich_binding_snapshot(state, binding).await;
            DaemonIpcResponse::success(
                request_id,
                json!({
                    "binding": enriched,
                    "wokenCount": woken_count,
                }),
            )
        }
        "session_binding.detach" | "local.sessionBinding.detach" => {
            if !is_strict_local_operator(caller.as_ref()) {
                return failure(
                    request_id,
                    codes::FORBIDDEN,
                    format!("{method} requires strict local operator authority"),
                );
            }
            let req: DetachBindingRequest = match serde_json::from_value(params) {
                Ok(req) => req,
                Err(error) => {
                    return failure(
                        request_id,
                        codes::INVALID_PARAMS,
                        format!("invalid {method} params: {error}"),
                    );
                }
            };
            let binding = match SessionBindings::new(&state.store)
                .detach(&req.agent_id, &req.session_id, now())
                .await
            {
                Ok(binding) => binding,
                Err(error) => return store_failure(request_id, error.to_contract_error()),
            };
            let enriched = match binding {
                Some(b) => Some(enrich_binding_snapshot(state, b).await),
                None => None,
            };
            DaemonIpcResponse::success(request_id, json!({ "binding": enriched }))
        }
        "session_binding.archive" | "local.sessionBinding.archive" => {
            if !is_strict_local_operator(caller.as_ref()) {
                return failure(
                    request_id,
                    codes::FORBIDDEN,
                    format!("{method} requires strict local operator authority"),
                );
            }
            let req: IdentityTarget = match serde_json::from_value(params) {
                Ok(req) => req,
                Err(error) => {
                    return failure(
                        request_id,
                        codes::INVALID_PARAMS,
                        format!("invalid {method} params: {error}"),
                    );
                }
            };
            let (_carrier, _runtime, core) = match change_identity(state, &req.agent_id, req.core_agent_id.as_deref()).await {
                Ok(change) => change,
                Err(e) => return store_failure(request_id, e),
            };
            let ts = now();
            let repo = SessionBindings::new(&state.store);
            let binding = match repo.archive_core(&req.agent_id, core.as_deref(), ts).await {
                Ok(binding) => binding,
                Err(error) => return store_failure(request_id, error.to_contract_error()),
            };
            let mut ids = vec![binding.agent_id.as_str()];
            if let Some(id) = core.as_deref() { ids.push(id); }
            let sessions = match Sessions::new(&state.store).list_all().await {
                Ok(rows) => rows.into_iter().filter(|row| row.is_agent() &&
                    row.agent_id.as_deref().is_some_and(|id| ids.contains(&id))).collect::<Vec<_>>(),
                Err(e) => return store_failure(request_id, e.to_contract_error()),
            };
            for row in &sessions {
                state.session_key_proofs.revoke_session_with_home(Path::new(state.nexus_home()), &row.session_id.0);
            }
            // Record terminal outcomes before stop expires pending work. Never silently lose a refusal.
            let mut dead = 0;
            let mut errors = Vec::new();
            for id in ids {
                let durable = DeliveryObligations::new(&state.store).dead_letter_for_archived_agent(id, ts).await;
                let volatile = Inbox::new(&state.store).mark_archived_for_agent(id, ts).await;
                match (durable, volatile) {
                    (Ok(d), Ok(v)) => dead += d.max(v),
                    (Err(e), _) | (_, Err(e)) => errors.push(e.to_string()),
                }
                if let Err(e) = crate::daemon::mcp_hub_client::revoke_agent_tokens_required(
                    Path::new(state.nexus_home()), id,
                ).await { errors.push(e.to_string()); }
            }
            let operator = super::live_command::operator_caller(state, caller.as_ref());
            let mut stopped_session_ids = Vec::new();
            for row in sessions {
                match super::boxed_dispatch(|| state.stop_agent_session(&operator, &row.session_id)).await {
                    Ok(_) => stopped_session_ids.push(row.session_id.0),
                    Err(e) => errors.push(e.message),
                }
            }
            if !errors.is_empty() {
                return failure(request_id, codes::INTERNAL_ERROR,
                    format!("Identity archived, {dead} pending deliveries retained. Cleanup failed: {}", errors.join(", ")));
            }
            let enriched = enrich_binding_snapshot(state, binding).await;
            DaemonIpcResponse::success(
                request_id,
                json!({
                    "binding": enriched,
                    "deadLetteredCount": dead,
                    "stoppedSessionIds": stopped_session_ids,
                }),
            )
        }
        "session_binding.unarchive" | "local.sessionBinding.unarchive" => {
            if !is_strict_local_operator(caller.as_ref()) {
                return failure(
                    request_id,
                    codes::FORBIDDEN,
                    format!("{method} requires strict local operator authority"),
                );
            }
            let req: IdentityTarget = match serde_json::from_value(params) {
                Ok(req) => req,
                Err(error) => {
                    return failure(
                        request_id,
                        codes::INVALID_PARAMS,
                        format!("invalid {method} params: {error}"),
                    );
                }
            };
            let (_carrier, _runtime, core) = match change_identity(state, &req.agent_id, req.core_agent_id.as_deref()).await {
                Ok(change) => change,
                Err(e) => return store_failure(request_id, e),
            };
            let repo = SessionBindings::new(&state.store);
            let runtime_id = core.as_deref().unwrap_or(&req.agent_id);
            let resume = match Sessions::new(&state.store).find_by_agent_id(runtime_id).await {
                Ok(row) => row,
                Err(e) => return store_failure(request_id, e.to_contract_error()),
            };
            let resume = match resume {
                Some(row) => match nexus_store::repos::IdentitySessions::new(&state.store).find(&row.session_id.0).await {
                    Ok(Some(descriptor)) if descriptor.agent_id == runtime_id => {
                        if row.transport.as_deref() == Some("acp")
                            && row.harness_session_id.as_deref().is_none_or(str::is_empty)
                            && descriptor.native_resume_key.as_deref().is_none_or(str::is_empty)
                        {
                            return failure(request_id, codes::INVALID_PARAMS,
                                "This agent has no saved ACP conversation to resume. It remains archived.");
                        }
                        Some(row)
                    }
                    Ok(Some(_)) => return failure(request_id, codes::FORBIDDEN, "Stored runtime belongs to another identity"),
                    Ok(None) => None,
                    Err(e) => return store_failure(request_id, e.to_contract_error()),
                },
                None => None,
            };
            let binding = match repo.unarchive_core(&req.agent_id, core.as_deref(), now()).await {
                Ok(binding) => binding,
                Err(error) => return store_failure(request_id, error.to_contract_error()),
            };
            if let Some(row) = resume {
                let sid = row.session_id.clone();
                if let Err(e) = super::boxed_dispatch(|| state.explicit_resume_row(row, None)).await {
                    // Keep both aliases fenced until the plugin can safely restore its archived row.
                    state.session_key_proofs.revoke_session_with_home(Path::new(state.nexus_home()), &sid.0);
                    let rollback = repo.archive_core(&req.agent_id, core.as_deref(), now()).await;
                    let operator = super::live_command::operator_caller(state, caller.as_ref());
                    let _ = super::boxed_dispatch(|| state.stop_agent_session(&operator, &sid)).await;
                    if let Err(error) = rollback {
                        return store_failure(request_id, error.to_contract_error());
                    }
                    return store_failure(request_id, e);
                }
            }
            let enriched = enrich_binding_snapshot(state, binding).await;
            DaemonIpcResponse::success(request_id, json!({ "binding": enriched }))
        }
        "session_binding.update_auth" | "local.sessionBinding.updateAuth" => {
            if !is_strict_local_operator(caller.as_ref()) {
                return failure(
                    request_id,
                    codes::FORBIDDEN,
                    format!("{method} requires strict local operator authority"),
                );
            }
            let req: UpdateAuthRequest = match serde_json::from_value(params) {
                Ok(req) => req,
                Err(error) => {
                    return failure(
                        request_id,
                        codes::INVALID_PARAMS,
                        format!("invalid {method} params: {error}"),
                    );
                }
            };
            let operator_pub = match load_pinned_operator_public_key_in_dir(
                &operator_public_key_dir(Path::new(state.nexus_home())),
            ) {
                Ok(pk) => pk,
                Err(error) => return store_failure(request_id, error.to_contract_error()),
            };
            let (_carrier, _runtime, core) = match change_identity(state, &req.agent_id, req.core_agent_id.as_deref()).await {
                Ok(change) => change,
                Err(e) => return store_failure(request_id, e),
            };
            let sessions = match Sessions::new(&state.store).list_all().await {
                Ok(rows) => rows,
                Err(e) => return store_failure(request_id, e.to_contract_error()),
            };
            let update = UpdateSessionBindingAuth {
                agent_id: req.agent_id,
                key_id: req.key_id,
                public_key: req.public_key,
                revoked_key_ids: req.revoked_key_ids,
                signed_tier: req.signed_tier,
            };
            let mut outcome = match SessionBindings::new(&state.store)
                .update_auth_for_core(&update, &operator_pub, now(), core.as_deref())
                .await
            {
                Ok(outcome) => outcome,
                Err(error) => return store_failure(request_id, error.to_contract_error()),
            };
            // Replace live proofs before any fallible hub RPC. Keep the OS roots of the running process.
            let mut rotated_session_proofs = 0usize;
            let home = Path::new(state.nexus_home());
            let runtime_id = core.as_deref().unwrap_or(&outcome.binding.agent_id);
            if !outcome.newly_revoked_keys.is_empty() {
                for row in &sessions {
                    let Some(id) = row.agent_id.as_deref() else { continue; };
                    if !row.is_agent() || (id != runtime_id && id != outcome.binding.agent_id) { continue; }
                    let sid = &row.session_id.0;
                    if !state.session_key_proofs.has_registered_key(sid) { continue; }
                    if row.client_key.as_deref().is_some_and(|key| state.session_key_proofs
                        .rotate_session_key_preserving_roots(home, sid, key).is_ok_and(|p| p.is_some())) {
                        rotated_session_proofs += 1;
                    } else {
                        state.session_key_proofs.revoke_session_with_home(home, sid);
                    }
                }
            }
            // `SessionBindings::update_auth` persists `pending_hub_reset_version` atomically
            // inside the binding transaction alongside `sessions.tier` (direction-ordered in
            // split-authority mode). Only clear that marker by exact confirmed version once the
            // live MCP Hub actually confirms `grantsReset: true`.
            let pending_reset_version = outcome.binding.pending_hub_reset_version;
            let needs_reset = pending_reset_version.is_some();
            // An adopted identity can have tokens issued under either immutable id.
            let sync = |id| crate::daemon::mcp_hub_client::sync_agent_auth_required(
                home, id, outcome.binding.tier.as_str(),
                outcome.binding.tier_version.max(0) as u64,
                &outcome.binding.revoked_key_ids, needs_reset,
            );
            let carrier = if runtime_id != outcome.binding.agent_id {
                sync(&outcome.binding.agent_id).await
            } else {
                Ok(true)
            };
            // Attempt the runtime even if the carrier could not be synced.
            let runtime = sync(runtime_id).await;
            let confirmed = match carrier.and_then(|first| runtime.map(|second| first && second)) {
                Ok(confirmed) => confirmed,
                Err(err) => {
                    let cleanup_note = if core.is_none() && outcome.previous_tier.is_none()
                        && outcome.binding.active_session_id.is_none()
                        && outcome.binding.status == SessionBindingStatus::Offline
                    {
                        match SessionBindings::new(&state.store)
                            .delete_unattached_at_version(
                                &outcome.binding.agent_id,
                                outcome.binding.status.as_str(),
                                outcome.binding.tier_version,
                                outcome.binding.updated_at,
                            )
                            .await
                        {
                            Ok(true) => " (unattached binding rolled back)".to_string(),
                            Ok(false) => {
                                " (warning: unattached binding was not rolled back because it changed concurrently)"
                                    .to_string()
                            }
                            Err(cleanup_err) => {
                                format!(
                                    " (warning: failed to roll back unattached binding: {cleanup_err})"
                                )
                            }
                        }
                    } else {
                        String::new()
                    };
                    return failure(
                        request_id,
                        codes::INTERNAL_ERROR,
                        format!(
                            "session binding updated, but live MCP Hub auth sync failed: {err}{cleanup_note}"
                        ),
                    );
                }
            };
            if let (true, Some(reset_version)) = (confirmed, pending_reset_version) {
                match SessionBindings::new(&state.store)
                    .clear_pending_hub_reset_if_version(&outcome.binding.agent_id, reset_version)
                    .await
                {
                    Ok(true) => outcome.binding.pending_hub_reset_version = None,
                    Ok(false) => {
                        // A newer downgrade already replaced pending_hub_reset_version; keep it.
                        if let Ok(Some(fresh)) = SessionBindings::new(&state.store)
                            .get(&outcome.binding.agent_id)
                            .await
                        {
                            outcome.binding.pending_hub_reset_version =
                                fresh.pending_hub_reset_version;
                        }
                    }
                    Err(err) => {
                        return failure(
                            request_id,
                            codes::INTERNAL_ERROR,
                            format!(
                                "hub downgrade reset succeeded, but failed to clear pending marker: {err}"
                            ),
                        );
                    }
                }
            }
            let enriched = enrich_binding_snapshot(state, outcome.binding).await;
            DaemonIpcResponse::success(
                request_id,
                json!({
                    "binding": enriched,
                    "tierDowngraded": outcome.tier_downgraded,
                    "newlyRevokedKeys": outcome.newly_revoked_keys,
                    "rotatedSessionProofs": rotated_session_proofs,
                }),
            )
        }
        "session_binding.get" | "local.sessionBinding.get" => {
            let req: AgentIdRequest = match serde_json::from_value(params) {
                Ok(req) => req,
                Err(error) => {
                    return failure(
                        request_id,
                        codes::INVALID_PARAMS,
                        format!("invalid {method} params: {error}"),
                    );
                }
            };
            let authorized = if is_strict_local_operator(caller.as_ref())
                || caller.as_ref().is_some_and(is_gateway_service)
            {
                true
            } else if let Some(evidence) = caller.as_ref() {
                resolve_registered_query_caller(state, evidence)
                    .await
                    .ok()
                    .and_then(|c| c.agent_id.map(|id| id.0))
                    .is_some_and(|own_id| own_id == req.agent_id.trim())
            } else {
                false
            };
            if !authorized {
                return failure(
                    request_id,
                    codes::FORBIDDEN,
                    format!("{method} requires local operator authority or matching agent caller"),
                );
            }
            let binding = match SessionBindings::new(&state.store)
                .get(req.agent_id.trim())
                .await
            {
                Ok(b) => b,
                Err(error) => return store_failure(request_id, error.to_contract_error()),
            };
            let enriched = match binding {
                Some(b) => Some(enrich_binding_snapshot(state, b).await),
                None => None,
            };
            DaemonIpcResponse::success(request_id, json!({ "binding": enriched }))
        }
        "events.lifecycle.since" | "local.events.lifecycle.since" => {
            if !is_strict_local_operator(caller.as_ref())
                && !caller.as_ref().is_some_and(is_gateway_service)
            {
                return failure(
                    request_id,
                    codes::FORBIDDEN,
                    format!("{method} requires local operator authority"),
                );
            }
            let req = if params.is_null() {
                LifecycleSinceRequest::default()
            } else {
                match serde_json::from_value::<LifecycleSinceRequest>(params) {
                    Ok(req) => req,
                    Err(error) => {
                        return failure(
                            request_id,
                            codes::INVALID_PARAMS,
                            format!("invalid {method} params: {error}"),
                        );
                    }
                }
            };
            let limit = req.limit.unwrap_or(200).clamp(1, 1000);
            let dev_events = DeveloperEvents::new(&state.store);
            let rows = match dev_events
                .since(AGENT_LIFECYCLE_TOPIC, req.after_seq.max(0))
                .await
            {
                Ok(rows) => rows,
                Err(error) => return store_failure(request_id, error.to_contract_error()),
            };
            let latest_seq = dev_events
                .latest_seq(AGENT_LIFECYCLE_TOPIC)
                .await
                .unwrap_or(req.after_seq.max(0));
            let node_id = nexus_common::derive_node_id().ok();
            let sessions = Sessions::new(&state.store);
            let mut events = Vec::with_capacity(rows.len().min(limit));
            for row in rows.into_iter().take(limit) {
                let parsed_data: Option<Value> = row
                    .data_json
                    .as_deref()
                    .and_then(|raw| serde_json::from_str(raw).ok());
                let mut agent_id = parsed_data
                    .as_ref()
                    .and_then(|v| v.get("agentId").and_then(Value::as_str))
                    .map(ToString::to_string);
                let mut harness = parsed_data
                    .as_ref()
                    .and_then(|v| v.get("harness").and_then(Value::as_str))
                    .map(ToString::to_string);
                let mut mode = parsed_data
                    .as_ref()
                    .and_then(|v| v.get("mode").and_then(Value::as_str))
                    .map(ToString::to_string);
                if (agent_id.is_none() || harness.is_none() || mode.is_none())
                    && row.session_id.is_some()
                {
                    if let Some(sid) = row.session_id.as_deref() {
                        if let Ok(Some(srow)) =
                            sessions.find_by_session_id(&SessionId(sid.into())).await
                        {
                            if agent_id.is_none() {
                                agent_id = srow.agent_id.clone();
                            }
                            if harness.is_none() {
                                harness = srow.agent.clone();
                            }
                            if mode.is_none() {
                                mode = Some(derive_session_mode(srow.transport.as_deref()).into());
                            }
                        }
                    }
                }
                let raw_phase = parsed_data
                    .as_ref()
                    .and_then(|v| v.get("phase").and_then(Value::as_str))
                    .or(row.lifecycle.as_deref())
                    .unwrap_or("unknown");
                let phase = normalize_lifecycle_phase(raw_phase);
                let ts = parsed_data
                    .as_ref()
                    .and_then(|v| v.get("ts").and_then(Value::as_i64))
                    .unwrap_or(row.created_at);
                let exit_reason = parsed_data
                    .as_ref()
                    .and_then(|v| v.get("exitReason").and_then(Value::as_str))
                    .map(ToString::to_string);
                let memory_span = parsed_data
                    .as_ref()
                    .and_then(|v| v.get("memorySpan").cloned())
                    .filter(|v| !v.is_null());
                let event_node = parsed_data
                    .as_ref()
                    .and_then(|v| v.get("node").and_then(Value::as_str))
                    .map(ToString::to_string)
                    .or_else(|| node_id.clone());

                events.push(json!({
                    "seq": row.seq,
                    "agentId": agent_id,
                    "sessionId": row.session_id,
                    "node": event_node,
                    "harness": harness,
                    "mode": mode,
                    "phase": phase,
                    "ts": ts,
                    "exitReason": exit_reason,
                    "memorySpan": memory_span,
                }));
            }
            DaemonIpcResponse::success(
                request_id,
                json!({
                    "events": events,
                    "latestSeq": latest_seq,
                }),
            )
        }
        _ => failure(
            request_id,
            codes::METHOD_NOT_FOUND,
            format!("unknown session binding method '{method}'"),
        ),
    }
}

pub(crate) fn derive_session_mode(transport: Option<&str>) -> &'static str {
    match transport {
        Some("pty") => "headed",
        Some("acp") | Some("codex-appserver") => "headless",
        _ => "headless",
    }
}

pub(crate) fn normalize_lifecycle_phase(raw: &str) -> &str {
    match raw {
        "register" | "attach" | "resume" | "started" => "started",
        "stopped" | "removed" | "offline" | "ended" => "ended",
        "dead" | "crashed" => "crashed",
        "turn_start" => "turn_start",
        "turn_end" => "turn_end",
        other => other,
    }
}

async fn enrich_binding_snapshot(state: &AppState, binding: SessionBindingRow) -> Value {
    let mut node = nexus_common::derive_node_id().ok();
    let mut harness: Option<String> = None;
    let mut mode: Option<String> = None;
    let mut presence: Option<String> = None;
    let mut last_seen_at: Option<String> = None;
    if let Some(ref sid) = binding.active_session_id {
        if let Ok(Some(srow)) = Sessions::new(&state.store)
            .find_by_session_id(&SessionId(sid.clone()))
            .await
        {
            harness = srow.agent.clone();
            mode = Some(derive_session_mode(srow.transport.as_deref()).to_string());
            presence = srow.presence.clone();
            last_seen_at = srow.last_heartbeat.map(|ts| ts.to_string());
        }
    }
    if node.is_none() {
        node = Some("local".to_string());
    }
    json!({
        "agentId": binding.agent_id,
        "activeSessionId": binding.active_session_id,
        "status": binding.status,
        "keyId": binding.key_id,
        "publicKey": binding.public_key,
        "revokedKeyIds": binding.revoked_key_ids,
        "tier": binding.tier,
        "tierVersion": binding.tier_version,
        "scopes": binding.scopes,
        "updatedAt": binding.updated_at,
        "node": node,
        "harness": harness,
        "mode": mode,
        "presence": presence,
        "lastSeenAt": last_seen_at,
    })
}
