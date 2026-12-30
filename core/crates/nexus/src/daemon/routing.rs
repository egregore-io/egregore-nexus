//! The transport-agnostic **request router**.
//!
//! [`route_request`] is the single entry point for RPC-style daemon operations: the store-backed command
//! worker builds a [`Request`] plus an optional resolved [`Caller`] and calls straight in here. It:
//!
//! 1. reads `req.method`,
//! 2. deserializes `req.params` into the registry type for that method (unit-param methods accept
//!    `null`/absent params),
//! 3. authenticates — `register` and `notify` are unauthenticated; every other method requires a
//!    resolved [`Caller`], and `admin.*` methods require an admin-tier caller before parsing the
//!    command-specific target,
//! 4. calls the matching port method on [`AppState`],
//! 5. serializes the result into `Response.result`, or maps a [`nexus_contracts::ContractError`]/routing
//!    failure into `Response.error` via [`nexus_contracts::codes`].
//!
//! serde lives here because the JSON-RPC envelope and command-intent rows store
//! `params`/`result` as `serde_json::Value`.

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use nexus_common::NexusError;
use nexus_contracts::{
    extract_action_id_from_params, is_remote_qualified_name, normalize_slash_command_name,
    resolve_action_id, validate_send_request, AckRequest, AckThreadsRequest, ActionOutcome,
    ActionOutcomeStatus, AdminAssignRequest, AdminGroupAssignRequest, AdminRenameRequest,
    AgentAccessGrantRequest, AgentAccessRevokeRequest, AgentCreateRequest,
    AgentCredentialCreateRequest, AgentCredentialRevokeRequest, AgentListRequest,
    AgentOwnerTransferRequest, AgentRuntimeListRequest, AgentShowRequest, AgentUpdateKind,
    ArchiveThreadRequest, AssignProjectRequest, AssignRoleRequest, Caller, ChannelRequest,
    ClearActionRequest, ConsumeRequest, ContractError, CreateThreadRequest, DeleteThreadRequest,
    DlqEntry, DlqListRequest, DlqListResponse, DlqMutationResponse, DlqPurgeRequest,
    DlqRequeueRequest, GrantTierRequest, HistoryRequest, InboxSubscribeRequest,
    InboxSubscribeResponse, InboxSubscriptionAckRequest, InboxSubscriptionBatch,
    InboxSubscriptionNextRequest, InboxSubscriptionNextResponse, InboxSubscriptionStatusResponse,
    InboxUnsubscribeRequest, InterruptRequest, InterruptResponse, JoinThreadRequest,
    LeaveThreadRequest, McpGrantAuditRequest, McpGrantEffect, McpGrantEffectiveRequest,
    McpGrantGlobalRequest, McpGrantListRequest, McpGrantMigrateAuthorityRequest,
    McpGrantResetRequest, McpGrantSetGlobalRequest, McpGrantSetRequest, MemberListRequest,
    MessageMetadataMergeRequest, MetadataGetRequest, MetadataSetRequest, ModelActionRequest,
    MonitorRequest, NexusBatch, NonMessageActionCode, NotifyRequest, NotifySendRequest,
    NotifyTarget, PushRequest, ReadRequest, RegisterRequest, RemoveRequest, RemoveResponse,
    RenameThreadRequest, Request, Response, RouteForwardRequest, RpcError, SearchRequest,
    SendRequest, SlashCommandActionRequest, SourceRef, SourceRegisterRequest, SpawnRequest,
    StatusRequest, SteerRequest, SubscribeRequest, ThreadMembersRequest, Tier,
    UnsubscribeRequest, WsEvent,
};
use nexus_store::repos::{
    caller_subscription_id, subscription_now, Agents, DeadLetterFilter, DeadLetterMutation,
    DeadLetterSelector, DeveloperEvents, Inbox, InboxSubscriptionBatchRow, InboxSubscriptions,
    Metadata, NewInboxSubscription, Sessions,
};
use nexus_store::types::SessionRow;

use crate::daemon::app::AppState;
use crate::daemon::slash_commands::{
    existing_model_target, has_headed_model_switch, is_model_switch, prompt_slash_action,
    text_control_error, PromptSlashAction,
};
use crate::error::{contract_to_rpc, invalid_params, method_not_found, unauthorized};

fn map_job_rpc_error(err: String) -> RpcError {
    if err == "forbidden" || err.starts_with("forbidden:") {
        RpcError {
            code: nexus_contracts::codes::FORBIDDEN,
            message: err,
            data: None,
        }
    } else {
        invalid_params(err)
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct AttachLifecycleRequest {
    session_id: nexus_contracts::SessionId,
}

fn deserialize_present_nullable_string<'de, D>(
    deserializer: D,
) -> Result<Option<Option<String>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Option::<String>::deserialize(deserializer).map(Some)
}

fn deserialize_present_nullable_value<'de, D>(
    deserializer: D,
) -> Result<Option<Option<Value>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Ok(Some(match Value::deserialize(deserializer)? {
        Value::Null => None,
        other => Some(other),
    }))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct OwnerProfileUpdateParams {
    #[serde(default)]
    name: Option<String>,
    #[serde(default, deserialize_with = "deserialize_present_nullable_string")]
    display_name: Option<Option<String>>,
    #[serde(default, deserialize_with = "deserialize_present_nullable_value")]
    avatar: Option<Option<Value>>,
    #[serde(default, deserialize_with = "deserialize_present_nullable_string")]
    email: Option<Option<String>>,
    #[serde(default)]
    share_email_with_peers: Option<bool>,
    #[serde(default)]
    expected_revision: Option<i64>,
}

async fn read_shared_owner_email(
    store: &nexus_store::Store,
) -> Result<Option<String>, NexusError> {
    let Some(owner) = Agents::new(store).find_human_owner().await? else {
        return Ok(None);
    };
    let profile = nexus_store::repos::OwnerProfile::new(store)
        .get(&owner.agent_id)
        .await?;
    Ok(profile
        .filter(|row| row.share_email_with_peers)
        .and_then(|row| row.email)
        .filter(|email| !email.trim().is_empty()))
}

async fn apply_owner_profile_update<F>(
    store: &nexus_store::Store,
    req: OwnerProfileUpdateParams,
    now_ms: i64,
    write_name: F,
) -> Result<Value, NexusError>
where
    F: Fn(&str) -> Result<String, NexusError>,
{
    // Pre-validate field formats before starting the atomic write transaction.
    let next_name = match req.name.as_deref() {
        Some(raw) => Some(nexus_store::repos::normalize_owner_display_name(raw)?),
        None => None,
    };
    let display_name_patch = match req.display_name {
        None => None,
        Some(None) => Some(Value::Null),
        Some(Some(raw)) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                Some(Value::Null)
            } else {
                Some(Value::String(
                    nexus_store::repos::normalize_owner_display_name(trimmed)?,
                ))
            }
        }
    };
    let email_provided = req.email.is_some();
    let parsed_email = match req.email {
        None => None,
        Some(None) => Some(None),
        Some(Some(raw)) => Some(nexus_store::repos::normalize_owner_email(Some(&raw))?),
    };

    // Perform owner lookup, revision check, metadata merge, rename, owner_profile upsert, and
    // revision advance inside ONE atomic identity write transaction. `WriteTxn` auto-rolls back
    // on drop if any step (including `write_name`) fails before `commit()`.
    let txn = store.begin_identity_write_txn("owner_profile_update").await?;

    let (owner_id, prev_name, cur_meta_json, cur_rev) = {
        let mut rows = txn
            .query(
                "SELECT agent_id, name, metadata_json, metadata_revision \
                 FROM agents \
                 WHERE agent_id LIKE 'h_%' AND role = 'owner' AND disabled_at IS NULL \
                 ORDER BY created_at ASC, agent_id ASC LIMIT 1",
                (),
            )
            .await?;
        let Some(row) = rows
            .next()
            .await
            .map_err(|e| NexusError::Store(e.to_string()))?
        else {
            return Err(NexusError::NotFound("owner identity not found".into()));
        };
        let agent_id: String = row.get(0).map_err(|e| NexusError::Store(e.to_string()))?;
        let name: Option<String> = row.get(1).map_err(|e| NexusError::Store(e.to_string()))?;
        let meta_json: Option<String> = row.get(2).map_err(|e| NexusError::Store(e.to_string()))?;
        let rev: Option<i64> = row.get(3).map_err(|e| NexusError::Store(e.to_string()))?;
        (agent_id, name, meta_json, rev.unwrap_or(0))
    };

    if let Some(expected) = req.expected_revision {
        if cur_rev != expected {
            return Err(NexusError::Conflict(format!(
                "owner profile revision mismatch: expected {expected}, current {cur_rev}"
            )));
        }
    }

    let existing_profile = {
        let mut rows = txn
            .query(
                "SELECT email, share_email_with_peers, updated_at_ms \
                 FROM owner_profile WHERE owner_id = ?1 LIMIT 1",
                libsql::params![owner_id.clone()],
            )
            .await?;
        match rows
            .next()
            .await
            .map_err(|e| NexusError::Store(e.to_string()))?
        {
            Some(row) => Some((
                row.get::<Option<String>>(0)
                    .map_err(|e| NexusError::Store(e.to_string()))?,
                row.get::<i64>(1)
                    .map_err(|e| NexusError::Store(e.to_string()))?
                    != 0,
                row.get::<i64>(2)
                    .map_err(|e| NexusError::Store(e.to_string()))?,
            )),
            None => None,
        }
    };
    let prev_email = existing_profile.as_ref().and_then(|(e, _, _)| e.clone());
    let prev_share = existing_profile.as_ref().is_some_and(|(_, s, _)| *s);
    let prev_updated_at = existing_profile.as_ref().map(|(_, _, t)| *t);

    let next_email = match parsed_email {
        None => prev_email.clone(),
        Some(val) => val,
    };
    let next_share = req.share_email_with_peers.unwrap_or(prev_share);
    let email_changed = next_email != prev_email;
    let share_changed = next_share != prev_share;

    let mut meta_val: Value = match cur_meta_json.as_deref() {
        None => json!({}),
        Some(raw) if raw.trim().is_empty() => json!({}),
        Some(raw) => serde_json::from_str(raw).map_err(|err| {
            NexusError::Invalid(format!("malformed owner metadata_json: {err}"))
        })?,
    };
    if !meta_val.is_object() {
        return Err(NexusError::Invalid(
            "malformed owner metadata_json: expected JSON object".into(),
        ));
    }
    let prev_meta_val = meta_val.clone();
    if let Some(obj) = meta_val.as_object_mut() {
        if let Some(v) = display_name_patch {
            if v.is_null() {
                obj.remove("displayName");
            } else {
                obj.insert("displayName".into(), v);
            }
        }
        if let Some(v) = req.avatar {
            match v {
                None => {
                    obj.remove(nexus_store::repos::metadata::AGENT_AVATAR_METADATA_KEY);
                }
                Some(av) => {
                    obj.insert(
                        nexus_store::repos::metadata::AGENT_AVATAR_METADATA_KEY.into(),
                        av,
                    );
                }
            }
        }
    }
    nexus_store::repos::metadata::normalize_and_validate_agent_avatar(&mut meta_val)?;
    let meta_changed = meta_val != prev_meta_val;

    let (active_name, renamed) = match next_name {
        Some(target_name) if prev_name.as_deref() != Some(target_name.as_str()) => {
            (target_name, true)
        }
        _ => (prev_name.clone().unwrap_or_default(), false),
    };

    let any_changed = renamed || meta_changed || email_changed || share_changed;
    let next_rev = if any_changed { cur_rev + 1 } else { cur_rev };

    if any_changed {
        let next_meta_json = serde_json::to_string(&meta_val)
            .map_err(|err| NexusError::Invalid(format!("serialize owner metadata: {err}")))?;
        let updated = txn
            .execute(
                "UPDATE agents \
                 SET name = ?1, metadata_json = ?2, metadata_revision = ?3 \
                 WHERE agent_id = ?4 AND COALESCE(metadata_revision, 0) = ?5",
                libsql::params![
                    active_name.clone(),
                    next_meta_json,
                    next_rev,
                    owner_id.clone(),
                    cur_rev
                ],
            )
            .await?;
        if updated == 0 {
            return Err(NexusError::Conflict(format!(
                "owner profile revision conflict on {owner_id} (expected {cur_rev})"
            )));
        }
    }

    let (out_email, out_share, out_updated_at) = if email_provided || share_changed {
        let share_flag = if next_share { 1i64 } else { 0i64 };
        txn.execute(
            "INSERT INTO owner_profile (owner_id, email, share_email_with_peers, updated_at_ms) \
             VALUES (?1, ?2, ?3, ?4) \
             ON CONFLICT(owner_id) DO UPDATE SET \
               email = excluded.email, \
               share_email_with_peers = excluded.share_email_with_peers, \
               updated_at_ms = excluded.updated_at_ms",
            libsql::params![owner_id.clone(), next_email.as_deref(), share_flag, now_ms],
        )
        .await?;
        (next_email, next_share, Some(now_ms))
    } else {
        (prev_email, prev_share, prev_updated_at)
    };

    // Sync the host operator display-name file BEFORE committing so a failure rolls back ALL
    // database writes (`agents.name`, `metadata_json`, `metadata_revision`, and `owner_profile`).
    let wrote_name = if renamed {
        write_name(&active_name)?;
        true
    } else {
        false
    };

    if let Err(err) = txn.commit().await {
        if wrote_name {
            if let Some(prev) = prev_name.as_deref() {
                let _ = write_name(prev);
            }
        }
        return Err(err);
    }

    Ok(json!({
        "ownerId": owner_id,
        "name": active_name,
        "displayName": meta_val.get("displayName").cloned().unwrap_or(Value::Null),
        "avatar": meta_val.get(nexus_store::repos::metadata::AGENT_AVATAR_METADATA_KEY).cloned().unwrap_or(Value::Null),
        "email": out_email,
        "shareEmailWithPeers": out_share,
        "revision": next_rev,
        "updatedAtMs": out_updated_at,
        "renamed": renamed,
    }))
}

fn bad_request(message: impl Into<String>) -> ContractError {
    ContractError {
        code: nexus_contracts::codes::INVALID_PARAMS,
        message: message.into(),
    }
}

/// Remove envelope action/trace IDs (`actionId`, `traceId`) from a JSON params object once,
/// returning any normalized ID that was present before stripping.
pub(crate) fn take_envelope_action_trace_ids(params: &mut Value) -> Option<String> {
    let extracted = extract_action_id_from_params(params);
    if let Some(fields) = params.as_object_mut() {
        fields.remove("actionId");
        fields.remove("traceId");
    }
    extracted
}

fn resolved_action_id(explicit_action_id: Option<&str>) -> String {
    resolve_action_id(explicit_action_id, nexus_common::new_trace_id)
}

fn outcome_status_for_error(code: i32) -> ActionOutcomeStatus {
    match code {
        nexus_contracts::codes::INVALID_PARAMS
        | nexus_contracts::codes::UNAUTHORIZED
        | nexus_contracts::codes::FORBIDDEN
        | nexus_contracts::codes::PAUSED
        | nexus_contracts::codes::ACTIVE_TURN_REQUIRED
        | nexus_contracts::codes::CONFLICT
        | nexus_contracts::codes::PRECONDITION_FAILED
        | nexus_contracts::codes::NOT_FOUND => ActionOutcomeStatus::Refused,
        _ => ActionOutcomeStatus::NotPossible,
    }
}

fn attach_action_outcome(mut value: Value, outcome: ActionOutcome) -> Value {
    if let Some(obj) = value.as_object_mut() {
        obj.insert("actionId".to_string(), Value::String(outcome.action_id.clone()));
        obj.insert(
            "actionOutcome".to_string(),
            serde_json::to_value(outcome).unwrap_or(Value::Null),
        );
    }
    value
}

fn rpc_error_with_action_outcome(mut error: RpcError, outcome: ActionOutcome) -> RpcError {
    let outcome_value = serde_json::to_value(&outcome).unwrap_or(Value::Null);
    error.data = Some(match error.data.take() {
        Some(Value::Object(mut map)) => {
            map.insert("actionId".to_string(), Value::String(outcome.action_id));
            map.insert("actionOutcome".to_string(), outcome_value);
            Value::Object(map)
        }
        _ => json!({
            "actionId": outcome.action_id,
            "actionOutcome": outcome_value,
        }),
    });
    error
}

fn action_outcome_for_error(
    action_id: String,
    code: NonMessageActionCode,
    command_name: Option<&str>,
    session_id: Option<nexus_contracts::SessionId>,
    error: &RpcError,
) -> ActionOutcome {
    let status = outcome_status_for_error(error.code);
    let mut outcome = match status {
        ActionOutcomeStatus::Refused => ActionOutcome::refused(action_id, code, &error.message),
        ActionOutcomeStatus::NotPossible => {
            ActionOutcome::not_possible(action_id, code, &error.message)
        }
        ActionOutcomeStatus::Done => ActionOutcome::done(action_id, code),
    };
    if let Some(name) = command_name {
        outcome = outcome.with_command_name(name);
    }
    if let Some(sid) = session_id {
        outcome = outcome.with_session(sid);
    }
    outcome
}

fn require_gateway_read(state: &AppState, method: &str) -> Result<(), RpcError> {
    if state.store.has_split_authority() {
        return Err(RpcError {
            code: nexus_contracts::codes::METHOD_NOT_FOUND,
            message: format!("{method} history is Gateway-owned; use the Nexus Gateway REST API"),
            data: None,
        });
    }
    Ok(())
}

/// Parse `params` (a `serde_json::Value`) into the registry type `T`. Absent params decode as
/// `null`, which `serde` accepts for unit-like / all-optional DTOs (the unit-param methods).
fn parse<T: DeserializeOwned>(params: &Option<Value>) -> Result<T, RpcError> {
    let v = params.clone().unwrap_or(Value::Null);
    serde_json::from_value(v).map_err(invalid_params)
}

/// Serialize a port result into `Response.result`.
fn ok<T: Serialize>(id: Option<nexus_contracts::RequestId>, value: T) -> Response {
    Response {
        jsonrpc: nexus_contracts::JSONRPC_VERSION.to_string(),
        id,
        result: Some(serde_json::to_value(value).unwrap_or(Value::Null)),
        error: None,
    }
}

/// Build an error `Response`.
fn err(id: Option<nexus_contracts::RequestId>, error: RpcError) -> Response {
    Response {
        jsonrpc: nexus_contracts::JSONRPC_VERSION.to_string(),
        id,
        result: None,
        error: Some(error),
    }
}

/// Require a resolved caller for an authenticated method.
fn require<'a>(caller: &'a Option<Caller>) -> Result<&'a Caller, RpcError> {
    caller
        .as_ref()
        .ok_or_else(|| unauthorized("authentication required"))
}

async fn notify_thread_add(
    state: &AppState,
    caller: &Caller,
    member: &str,
    thread: &str,
) -> Result<(), RpcError> {
    let body = json!({
        "event": "thread.added",
        "thread": thread,
        "member": member,
        "addedBy": caller.name,
    })
    .to_string();
    state
        .bus
        .notify(
            caller,
            NotifySendRequest {
                target: NotifyTarget::Name {
                    name: member.to_string(),
                },
                source: Some("nexus-thread".into()),
                body,
                idempotency_key: None,
                quiet: true,
            },
        )
        .await
        .map(|_| ())
        .map_err(|e| contract_to_rpc(&e))
}

async fn prompt_target_row_by_session(
    state: &AppState,
    session: &nexus_contracts::SessionId,
) -> Result<SessionRow, RpcError> {
    Sessions::new(&state.store)
        .find_by_session_id(session)
        .await
        .map_err(|e| contract_to_rpc(&e.to_contract_error()))?
        .ok_or_else(|| {
            invalid_params(format!(
                "prompt target session {} was not found after revive",
                session.0
            ))
        })
}

fn extract_expected_runtime_id(params: Option<&Value>) -> Result<Option<String>, RpcError> {
    let Some(raw) = params.and_then(|value| value.get("expectedRuntimeId")) else {
        return Ok(None);
    };
    if raw.is_null() {
        return Ok(None);
    }
    let Some(runtime_id) = raw.as_str().map(str::trim).filter(|s| !s.is_empty()) else {
        return Err(invalid_params(
            "expectedRuntimeId must be a non-empty string",
        ));
    };
    Ok(Some(runtime_id.to_string()))
}

fn extract_expected_thread_id(params: Option<&Value>) -> Result<Option<String>, RpcError> {
    let Some(raw) = params.and_then(|value| value.get("expectedThreadId")) else {
        return Ok(None);
    };
    if raw.is_null() {
        return Ok(None);
    }
    let Some(thread_id) = raw.as_str().map(str::trim).filter(|s| !s.is_empty()) else {
        return Err(invalid_params(
            "expectedThreadId must be a non-empty string",
        ));
    };
    Ok(Some(thread_id.to_string()))
}

/// The messages a send says it answers. Whether that is true, the bus finds out.
fn extract_answers(params: Option<&Value>) -> Result<Vec<nexus_contracts::MessageId>, RpcError> {
    match params.and_then(|value| value.get("answers")) {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(raw) => serde_json::from_value(raw.clone())
            .map_err(|_| invalid_params("answers must be a list of message IDs")),
    }
}

/// Exact selectors authorize dispatch against existing identity, never resurrection.
/// Compaction needs only the foreground turn to be finished. Live background work never blocks
/// it; the harness refuses on its own if it cannot compact. During a foreground turn the request
/// is held (nothing is sent) and the command worker sends it once the turn ends.
fn hold_compact_until_foreground_turn_ends(
    state: &AppState,
    session: &nexus_contracts::SessionId,
) -> Result<(), RpcError> {
    if state.ws.is_foreground_turn_active(&session.0) == Some(true) {
        return Err(contract_to_rpc(&nexus_contracts::ContractError {
            code: nexus_contracts::codes::CONFLICT,
            message: crate::daemon::idle::foreground_turn_hold_error(
                crate::daemon::idle::COMPACT_HELD_FOR_TURN,
            ),
        }));
    }
    Ok(())
}

/// This is a routing check, not proof of native admission or lifecycle exclusivity.
async fn resolve_session_dispatch_target(
    state: &AppState,
    caller: &Caller,
    agent_id: Option<&nexus_contracts::AgentId>,
    name: &str,
    expected_session: Option<&nexus_contracts::SessionId>,
    expected_runtime_id: Option<&str>,
) -> Result<nexus_contracts::SessionId, RpcError> {
    if expected_session.is_some() || expected_runtime_id.is_some() {
        let agent = agent_id.ok_or_else(|| {
            invalid_params("expectedSessionId/expectedRuntimeId requires agentId")
        })?;
        let session = Sessions::new(&state.store)
            .active_runtime_session_for_agent(&agent.0)
            .await
            .map_err(|error| contract_to_rpc(&error.to_contract_error()))?;
        return session
            .filter(|row| {
                expected_session.map_or(true, |expected| &row.session_id == expected)
                    && expected_runtime_id.map_or(true, |rt| row.session_id.0 == rt)
            })
            .map(|row| row.session_id)
            .ok_or_else(|| {
                invalid_params(
                    "expectedSessionId/expectedRuntimeId does not match the agent's existing active runtime session",
                )
            });
    }
    match agent_id {
        Some(agent_id) => ensure_alive_agent_by_id(state, agent_id).await,
        None => state
            .ensure_alive(name, &caller.project)
            .await
            .map_err(|error| contract_to_rpc(&error)),
    }
}

/// Resolve the dispatch target for a durable `harness.prompt` or `harness.steer`.
///
/// When `boot_wait_attempt` is `Some` (only for durable `harness.prompt`, never `harness.steer`),
/// an exact `expectedSessionId`/`expectedRuntimeId` that belongs to `agent_id` while the agent has
/// NO active runtime yet (still booting/reviving) defers via `mark_boot_wait_deferred` instead of
/// failing immediately. A mismatched active session or unknown/foreign session ID STILL fails
/// immediately with `-32602`.
async fn resolve_prompt_session_dispatch_target(
    state: &AppState,
    caller: &Caller,
    agent_id: Option<&nexus_contracts::AgentId>,
    name: &str,
    expected_session: Option<&nexus_contracts::SessionId>,
    expected_runtime_id: Option<&str>,
    boot_wait_attempt: Option<&crate::daemon::command_worker::PromptAttempt>,
) -> Result<nexus_contracts::SessionId, RpcError> {
    if expected_session.is_some() || expected_runtime_id.is_some() {
        let agent = agent_id.ok_or_else(|| {
            invalid_params("expectedSessionId/expectedRuntimeId requires agentId")
        })?;
        if let (Some(expected), Some(runtime_id)) = (expected_session, expected_runtime_id) {
            if expected.0 != runtime_id {
                return Err(invalid_params(
                    "expectedSessionId/expectedRuntimeId does not match the agent's existing active runtime session",
                ));
            }
        }
        let ready_epoch = state.store.events().runtime_activated().epoch();
        let active = Sessions::new(&state.store)
            .active_runtime_session_for_agent(&agent.0)
            .await
            .map_err(|error| contract_to_rpc(&error.to_contract_error()))?;
        if let Some(row) = active {
            let matches = expected_session.map_or(true, |expected| &row.session_id == expected)
                && expected_runtime_id.map_or(true, |rt| row.session_id.0 == rt);
            return if matches {
                Ok(row.session_id)
            } else {
                Err(invalid_params(
                    "expectedSessionId/expectedRuntimeId does not match the agent's existing active runtime session",
                ))
            };
        }
        // No active runtime yet for this agent. If this is a durable prompt attempt and the
        // expected session belongs to this agent (e.g. reboot / startup revival in progress),
        // defer until the runtime-ready event arrives or the boot wait window expires.
        if let Some(attempt) = boot_wait_attempt {
            if let Some(expected_id) = expected_session
                .map(|id| id.0.as_str())
                .or(expected_runtime_id)
            {
                let runtime_row = nexus_store::repos::AgentRuntimes::new(&state.store)
                    .find_by_runtime_id(expected_id)
                    .await
                    .map_err(|error| contract_to_rpc(&error.to_contract_error()))?;
                let session_row = Sessions::new(&state.store)
                    .find_by_session_id(&nexus_contracts::SessionId(expected_id.to_string()))
                    .await
                    .map_err(|error| contract_to_rpc(&error.to_contract_error()))?;
                let runtime_owned = runtime_row
                    .as_ref()
                    .is_some_and(|row| row.agent_id == agent.0);
                let session_owned = session_row
                    .as_ref()
                    .is_some_and(|row| row.agent_id.as_deref() == Some(agent.0.as_str()));
                let runtime_foreign = runtime_row
                    .as_ref()
                    .is_some_and(|row| row.agent_id != agent.0);
                let session_foreign = session_row
                    .as_ref()
                    .is_some_and(|row| row.agent_id.as_deref() != Some(agent.0.as_str()));
                if (runtime_owned || session_owned) && !runtime_foreign && !session_foreign {
                    attempt.mark_boot_wait_deferred(
                        nexus_contracts::SessionId(expected_id.to_string()),
                        ready_epoch,
                    );
                    return Err(invalid_params(
                        "agent runtime is still starting; prompt waiting for agent readiness",
                    ));
                }
            }
        }
        return Err(invalid_params(
            "expectedSessionId/expectedRuntimeId does not match the agent's existing active runtime session",
        ));
    }
    resolve_session_dispatch_target(
        state,
        caller,
        agent_id,
        name,
        expected_session,
        expected_runtime_id,
    )
    .await
}

/// Model controls, including rejected steer/queue attempts, must never revive a headed session.
async fn resolve_prompt_or_steer_row(
    state: &AppState,
    caller: &Caller,
    agent_id: Option<&nexus_contracts::AgentId>,
    name: &str,
    expected: Option<&nexus_contracts::SessionId>,
    expected_runtime_id: Option<&str>,
    text: &str,
    boot_wait_attempt: Option<&crate::daemon::command_worker::PromptAttempt>,
) -> Result<SessionRow, RpcError> {
    if expected.is_none() && expected_runtime_id.is_none() && is_model_switch(text) {
        let row = existing_model_target(&state.store, agent_id.map(|id| id.0.as_str()), name)
            .await
            .map_err(|e| contract_to_rpc(&e))?
            .ok_or_else(|| invalid_params("model switch requires an existing session"))?;
        if has_headed_model_switch(&row) {
            return Ok(row);
        }
        let session = state
            .ensure_alive_row(row)
            .await
            .map_err(|e| contract_to_rpc(&e))?;
        return prompt_target_row_by_session(state, &session).await;
    }
    let session = resolve_prompt_session_dispatch_target(
        state,
        caller,
        agent_id,
        name,
        expected,
        expected_runtime_id,
        boot_wait_attempt,
    )
    .await?;
    prompt_target_row_by_session(state, &session).await
}

async fn ensure_alive_agent_by_id(
    state: &AppState,
    agent_id: &nexus_contracts::AgentId,
) -> Result<nexus_contracts::SessionId, RpcError> {
    let agent = Agents::new(&state.store)
        .find_by_id(&agent_id.0)
        .await
        .map_err(|e| contract_to_rpc(&e.to_contract_error()))?
        .ok_or_else(|| {
            contract_to_rpc(
                &NexusError::NotFound(format!("agent id {} does not exist", agent_id.0))
                    .to_contract_error(),
            )
        })?;
    state
        .ensure_alive_agent(&agent.agent_id)
        .await
        .map_err(|e| contract_to_rpc(&e))
}

/// Require an admin-tier caller before an `admin.*` operation parses or resolves its target.
///
/// Most admin operations delegate to [`nexus_admin::Admin`], which also tier-guards. The dispatch
/// guard is still load-bearing because a few daemon-local admin verbs (`remove`/`evict`/`delete`
/// and group assignment) call app-level helpers directly and must not leak lookup results to an
/// agent-tier caller.
fn require_admin<'a>(caller: &'a Option<Caller>) -> Result<&'a Caller, RpcError> {
    let c = require(caller)?;
    if c.tier == Tier::Admin {
        Ok(c)
    } else {
        Err(unauthorized("admin tier required"))
    }
}

/// The user's reach (admin, or a system identity; the `thread.write` action) without any admin
/// command. Used for user abilities such as thread management.
fn require_user_reach<'a>(caller: &'a Option<Caller>) -> Result<&'a Caller, RpcError> {
    let c = require(caller)?;
    match nexus_identity::permissions::authorize(c, "thread.write") {
        Ok(()) => Ok(c),
        Err(_) => Err(unauthorized("admin or system tier required")),
    }
}

fn require_admin_or_owner_peer<'a>(caller: &'a Option<Caller>) -> Result<&'a Caller, RpcError> {
    let c = require(caller)?;
    if c.tier == Tier::Admin || super::device_authority::is_verified_owner_peer_caller(c) {
        Ok(c)
    } else {
        Err(unauthorized("admin tier required"))
    }
}

async fn authorize_conversation_steps_read(
    state: &AppState,
    caller: &Caller,
    session_id: &str,
) -> Result<(), RpcError> {
    if caller.tier == Tier::Admin || super::device_authority::is_verified_owner_peer_caller(caller)
    {
        return Ok(());
    }
    if caller.session.0 == session_id {
        return Ok(());
    }
    if let Some(caller_agent) = caller.agent_id.as_ref().map(|a| a.0.as_str()) {
        let owns_session = Sessions::new(&state.store)
            .find_by_session_id(&nexus_contracts::SessionId(session_id.to_string()))
            .await
            .ok()
            .flatten()
            .is_some_and(|row| row.agent_id.as_deref() == Some(caller_agent));
        if owns_session {
            return Ok(());
        }
    }
    Err(unauthorized(
        "not authorized to read conversation steps for another session",
    ))
}

fn parse_dlq_since(raw: Option<&str>) -> Result<Option<i64>, ContractError> {
    let Some(raw) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    if let Ok(ts) = raw.parse::<i64>() {
        return Ok(Some(ts));
    }
    if raw.len() < 2 {
        return Err(bad_request("invalid --since value"));
    }
    let (num, unit) = raw.split_at(raw.len() - 1);
    let amount = num
        .parse::<i64>()
        .map_err(|_| bad_request("invalid --since value"))?;
    let millis = match unit {
        "s" => amount * 1_000,
        "m" => amount * 60_000,
        "h" => amount * 60 * 60_000,
        "d" => amount * 24 * 60 * 60_000,
        _ => return Err(bad_request("invalid --since value")),
    };
    Ok(Some(nexus_common::now().saturating_sub(millis)))
}

fn dlq_filter(
    for_target: Option<String>,
    since: Option<String>,
    limit: Option<u32>,
) -> Result<DeadLetterFilter, ContractError> {
    Ok(DeadLetterFilter {
        target: for_target,
        since: parse_dlq_since(since.as_deref())?,
        limit: limit.unwrap_or_default(),
    })
}

fn dlq_selector(
    in_flight_id: Option<String>,
    for_target: Option<String>,
    since: Option<String>,
) -> Result<DeadLetterSelector, ContractError> {
    if let Some(id) = in_flight_id {
        if id.trim().is_empty() {
            return Err(bad_request("inFlightId cannot be empty"));
        }
        return Ok(DeadLetterSelector::InFlightId(id));
    }
    if for_target.is_none() && since.is_none() {
        return Err(bad_request(
            "dlq batch mutation requires inFlightId or --for/--since filter",
        ));
    }
    Ok(DeadLetterSelector::Filter(dlq_filter(
        for_target, since, None,
    )?))
}

fn dlq_entry(row: nexus_store::repos::DeadLetterEntry) -> DlqEntry {
    DlqEntry {
        in_flight_id: row.in_flight_id,
        message_id: row.message_id,
        sender: row.sender,
        recipient_name: row.recipient_name,
        recipient_agent_id: row.recipient_agent_id.map(nexus_contracts::AgentId),
        recipient_session: row.recipient_session,
        created_at: row.created_at,
        dead_lettered_at: row.dead_lettered_at,
        attempt_count: row.attempt_count,
        error_code: row.error_code,
        error_reason: row.error_reason,
        error_details: row.error_details,
        body_preview: row.body_preview,
    }
}

fn dlq_mutation_response(mutation: DeadLetterMutation) -> DlqMutationResponse {
    DlqMutationResponse {
        count: mutation.count,
        in_flight_ids: mutation.in_flight_ids,
    }
}

async fn append_dlq_event(state: &AppState, caller: &Caller, lifecycle: &str, ids: &[String]) {
    let data = serde_json::json!({
        "count": ids.len(),
        "inFlightIds": ids,
    })
    .to_string();
    if let Err(error) = DeveloperEvents::new(&state.store)
        .append_agent_lifecycle_with_data(
            &caller.name,
            &caller.session,
            lifecycle,
            None,
            Some(&data),
            nexus_common::now(),
        )
        .await
    {
        tracing::warn!(
            error = %error,
            lifecycle,
            "dlq developer-event telemetry append failed"
        );
    }
}

async fn admin_dlq_list(
    state: &AppState,
    req: DlqListRequest,
) -> Result<DlqListResponse, ContractError> {
    let filter = dlq_filter(req.for_target, req.since, req.limit)?;
    let rows = Inbox::new(&state.store)
        .dead_letters(filter)
        .await
        .map_err(|e| e.to_contract_error())?;
    Ok(DlqListResponse {
        total: rows.len() as u64,
        rows: rows.into_iter().map(dlq_entry).collect(),
    })
}

async fn admin_dlq_requeue(
    state: &AppState,
    caller: &Caller,
    req: DlqRequeueRequest,
) -> Result<DlqMutationResponse, ContractError> {
    let selector = dlq_selector(req.in_flight_id, req.for_target, req.since)?;
    let mutation = Inbox::new(&state.store)
        .requeue_dead_letters(selector)
        .await
        .map_err(|e| e.to_contract_error())?;
    if mutation.count > 0 {
        append_dlq_event(state, caller, "dlq.requeue", &mutation.in_flight_ids).await;
        state.drive_explicit_delivery_requeue().await;
    }
    Ok(dlq_mutation_response(mutation))
}

async fn admin_dlq_purge(
    state: &AppState,
    caller: &Caller,
    req: DlqPurgeRequest,
) -> Result<DlqMutationResponse, ContractError> {
    let is_batch = req.in_flight_id.is_none();
    if is_batch && !req.yes {
        return Err(bad_request("batch dlq purge requires yes=true"));
    }
    let selector = dlq_selector(req.in_flight_id, req.for_target, req.since)?;
    let mutation = Inbox::new(&state.store)
        .purge_dead_letters(selector)
        .await
        .map_err(|e| e.to_contract_error())?;
    if mutation.count > 0 {
        append_dlq_event(state, caller, "dlq.purge", &mutation.in_flight_ids).await;
    }
    Ok(dlq_mutation_response(mutation))
}

const MAX_INBOX_SUBSCRIPTION_NEXT_TIMEOUT_MS: u32 = 1_000;

async fn inbox_subscribe(
    state: &AppState,
    caller: &Caller,
    req: InboxSubscribeRequest,
) -> Result<InboxSubscribeResponse, RpcError> {
    if let Some(row) = Sessions::new(&state.store)
        .find_by_session_id(&caller.session)
        .await
        .map_err(|error| contract_to_rpc(&error.to_contract_error()))?
    {
        if row.is_agent() && !AppState::is_externally_drained_session(&row) {
            return Err(invalid_params(
                "managed agent inbox is daemon-owned; use automatic delivery instead of inbox.subscribe",
            ));
        }
    }
    let subscription_id = caller_subscription_id(&caller.project, &caller.session.0);
    InboxSubscriptions::new(&state.store)
        .upsert_active(NewInboxSubscription {
            subscription_id: subscription_id.clone(),
            project: caller.project.clone(),
            caller_name: caller.name.clone(),
            caller_session_id: caller.session.0.clone(),
            caller_agent_id: caller.agent_id.as_ref().map(|id| id.0.clone()),
            caller_client_key: session_client_key(state, caller).await?,
            timeout_ms: req.timeout_ms.map(i64::from),
            max: req.max.map(i64::from),
            created_at: subscription_now(),
        })
        .await
        .map_err(|e| contract_to_rpc(&e.to_contract_error()))?;
    state.claim_inbox_subscription_delivery(&caller.session);
    Ok(InboxSubscribeResponse {
        subscription_id,
        active: true,
    })
}

async fn inbox_subscription_next(
    state: &AppState,
    caller: &Caller,
    req: InboxSubscriptionNextRequest,
) -> Result<InboxSubscriptionNextResponse, RpcError> {
    let repo = InboxSubscriptions::new(&state.store);
    let subscription = require_owned_subscription(&repo, caller, &req.subscription_id).await?;
    if let Some(row) = repo
        .pending_batch(&req.subscription_id)
        .await
        .map_err(|e| contract_to_rpc(&e.to_contract_error()))?
    {
        return Ok(InboxSubscriptionNextResponse {
            batch: Some(subscription_batch_from_row(row)?),
        });
    }

    let timeout_ms = req
        .timeout_ms
        .or_else(|| {
            subscription
                .timeout_ms
                .and_then(|value| u32::try_from(value).ok())
        })
        .map(|value| value.min(MAX_INBOX_SUBSCRIPTION_NEXT_TIMEOUT_MS));
    let max = subscription.max.and_then(|value| u32::try_from(value).ok());
    let batch = state
        .realtime
        .consume(caller, ConsumeRequest { timeout_ms, max })
        .await
        .map_err(|e| contract_to_rpc(&e))?;
    if batch.counts.total == 0 {
        return Ok(InboxSubscriptionNextResponse { batch: None });
    }
    let row = match repo
        .insert_pending_batch(&req.subscription_id, &batch, subscription_now())
        .await
        .map_err(|e| contract_to_rpc(&e.to_contract_error()))?
    {
        Some(row) => Some(row),
        None => repo
            .pending_batch(&req.subscription_id)
            .await
            .map_err(|e| contract_to_rpc(&e.to_contract_error()))?,
    };
    repo.mark_drained(&req.subscription_id, subscription_now())
        .await
        .map_err(|e| contract_to_rpc(&e.to_contract_error()))?;
    Ok(InboxSubscriptionNextResponse {
        batch: row.map(subscription_batch_from_row).transpose()?,
    })
}

async fn inbox_subscription_ack(
    state: &AppState,
    caller: &Caller,
    req: InboxSubscriptionAckRequest,
) -> Result<InboxSubscriptionStatusResponse, RpcError> {
    let repo = InboxSubscriptions::new(&state.store);
    let _ = require_owned_subscription(&repo, caller, &req.subscription_id).await?;
    let updated = repo
        .acknowledge_pull_batch(
            &req.subscription_id,
            &req.batch_id,
            &caller.session,
            subscription_now(),
        )
        .await
        .map_err(|e| contract_to_rpc(&e.to_contract_error()))?;
    if !updated {
        return Err(invalid_params(format!(
            "subscription batch {} is not pending for {}",
            req.batch_id, req.subscription_id
        )));
    }
    Ok(InboxSubscriptionStatusResponse {
        subscription_id: req.subscription_id,
        active: true,
    })
}

async fn inbox_unsubscribe(
    state: &AppState,
    caller: &Caller,
    req: InboxUnsubscribeRequest,
) -> Result<InboxSubscriptionStatusResponse, RpcError> {
    let repo = InboxSubscriptions::new(&state.store);
    let _ = require_owned_subscription(&repo, caller, &req.subscription_id).await?;
    repo.mark_inactive(&req.subscription_id, subscription_now())
        .await
        .map_err(|e| contract_to_rpc(&e.to_contract_error()))?;
    // Subscribing transfers this session's inbox from the daemon-owned harness loop to the
    // durable pull consumer. Once that claim is inactive, immediately restore the harness loop
    // (if this caller is an injectable agent) so pending and future messages auto-wake again.
    state.ensure_agent_loop(&caller.project, &caller.name).await;
    Ok(InboxSubscriptionStatusResponse {
        subscription_id: req.subscription_id,
        active: false,
    })
}

async fn session_client_key(state: &AppState, caller: &Caller) -> Result<Option<String>, RpcError> {
    Ok(Sessions::new(&state.store)
        .find_by_session_id(&caller.session)
        .await
        .map_err(|e| contract_to_rpc(&e.to_contract_error()))?
        .and_then(|row| row.client_key))
}

/// The verified local operator (zero-login local mode): the only principal allowed to press
/// harness controls such as send_now.
pub(crate) fn is_local_operator_caller(caller: &Caller) -> bool {
    caller.session.0 == crate::local_operator::LOCAL_OPERATOR_SESSION_ID
        && caller.tier == Tier::Admin
        && caller.locality == nexus_contracts::Locality::Local
        && caller.agent_id.is_none()
}

async fn authenticated_caller_kind(state: &AppState, caller: &Caller) -> Result<String, RpcError> {
    if caller.session.0 == crate::local_operator::LOCAL_OPERATOR_SESSION_ID {
        return Ok(nexus_contracts::entity_kind::dotted(
            nexus_contracts::Locality::Local,
            nexus_contracts::Kind::Human,
        ));
    }
    if super::device_authority::is_verified_owner_peer_caller(caller) {
        return Ok(nexus_contracts::entity_kind::dotted(
            nexus_contracts::Locality::Trusted,
            nexus_contracts::Kind::Human,
        ));
    }
    if super::device_authority::is_verified_gateway_owner_caller(caller) {
        return Ok(nexus_contracts::entity_kind::dotted(
            caller.locality,
            nexus_contracts::Kind::Human,
        ));
    }
    if super::device_authority::is_verified_device_caller(caller) {
        return Ok(nexus_contracts::entity_kind::dotted(
            nexus_contracts::Locality::External,
            nexus_contracts::Kind::Human,
        ));
    }
    Ok(Sessions::new(&state.store)
        .find_by_session_id(&caller.session)
        .await
        .map_err(|e| contract_to_rpc(&e.to_contract_error()))?
        .map(|row| row.kind)
        .unwrap_or_else(|| "agent".into()))
}

async fn require_owned_subscription(
    repo: &InboxSubscriptions<'_>,
    caller: &Caller,
    subscription_id: &str,
) -> Result<nexus_store::repos::InboxSubscriptionRow, RpcError> {
    let row = repo
        .get(subscription_id)
        .await
        .map_err(|e| contract_to_rpc(&e.to_contract_error()))?
        .ok_or_else(|| invalid_params(format!("subscription {subscription_id} not found")))?;
    if row.caller_session_id != caller.session.0 {
        return Err(unauthorized("subscription belongs to a different caller"));
    }
    if row.status != "active" {
        return Err(invalid_params(format!(
            "subscription {subscription_id} is not active"
        )));
    }
    Ok(row)
}

fn subscription_batch_from_row(
    row: InboxSubscriptionBatchRow,
) -> Result<InboxSubscriptionBatch, RpcError> {
    let batch: NexusBatch = serde_json::from_str(&row.batch_json).map_err(invalid_params)?;
    Ok(InboxSubscriptionBatch {
        batch_id: row.batch_id,
        subscription_id: row.subscription_id,
        batch,
    })
}

/// The shared method registry. Daemon ingress paths call this with a parsed [`Request`] and the
/// caller resolved by that path (`None` until authenticated). Always returns a [`Response`] — port
/// errors become `Response.error`, never a panic.
/// Execute the `"send"` RPC directly so internal callers (such as scheduled jobs)
/// do not nest a second `route_request_inner` frame on the caller's stack.
pub(crate) async fn route_send_request(
    state: &AppState,
    c: &Caller,
    p: &Option<Value>,
    provenance: nexus_contracts::VerifiedMessageProvenance,
) -> Result<Value, RpcError> {
    let expected_thread_id = extract_expected_thread_id(p.as_ref())?;
    let answers = extract_answers(p.as_ref())?;
    let r: SendRequest = parse(p)?;
    validate_send_request(&r).map_err(|e| contract_to_rpc(&e))?;
    // A thread post must reach its agent MEMBERS, not just sit in their inboxes. After the
    // bus writes the fan-out, wake every agent member (ensure adapter + drain loop) so the
    // just-posted message is drained + injected and they reply — the "everyone in the thread
    // sees it and responds" contract. DMs/topics keep their existing paths.
    let post_thread = match &r.to {
        nexus_contracts::SendTarget::Post { thread } => Some(thread.clone()),
        _ => None,
    };
    if expected_thread_id.is_some() && post_thread.is_none() {
        return Err(invalid_params(
            "expectedThreadId is only valid for thread posts",
        ));
    }
    let dm_target = match &r.to {
        nexus_contracts::SendTarget::Dm { name, agent_id } => {
            Some((name.clone(), agent_id.clone()))
        }
        _ => None,
    };
    let need_dm_inbox_handoff =
        dm_target.is_some() && state.plugin_runtime.has_identities_inbox();
    let is_quiet_delivery = r
        .metadata
        .as_ref()
        .and_then(|m| m.get(nexus_bus::broadcast_messages::MESSAGE_DELIVERY_METADATA_KEY))
        .and_then(|v| v.as_str())
        .is_some_and(|d| d.trim().eq_ignore_ascii_case("quiet"));
    if !is_quiet_delivery {
        if let Some((name, agent_id)) = &dm_target {
            state
                .hold_cold_dm_target(name.as_deref(), agent_id.as_ref())
                .await;
        }
    }
    let dm_availability_target = dm_target.clone();
    let dm_from_script = matches!(
        provenance.kind,
        Some(nexus_contracts::Kind::System | nexus_contracts::Kind::Notification)
    ) || provenance
        .via
        .as_deref()
        .is_some_and(|v| v.contains("job") || v.contains("script"));
    let send_started = std::time::Instant::now();
    let mut out = state
        .bus
        .send_in_context(
            c,
            r,
            nexus_contracts::SendContext {
                expected_thread_id: expected_thread_id.clone(),
                provenance,
                answers,
            },
        )
        .await
        .map_err(|e| contract_to_rpc(&e))?;
    let accept_duration_ms = send_started.elapsed().as_millis() as u64;
    let committed_content = if need_dm_inbox_handoff || post_thread.is_some() {
        nexus_store::repos::Messages::new(&state.store)
            .get_committed_content(&out.message_id)
            .await
            .ok()
            .flatten()
    } else {
        None
    };
    if let Some((name, agent_id)) = dm_target {
        let to_label = name
            .as_deref()
            .or_else(|| agent_id.as_ref().map(|id| id.0.as_str()))
            .unwrap_or("-");
        crate::daemon::delivery_timeline::log_accepted_timed(
            &out.message_id.0,
            &c.name,
            to_label,
            "dm",
            accept_duration_ms,
        );
        if need_dm_inbox_handoff {
            if let Some((body_text, summary_text, _)) = committed_content.as_ref() {
                let resolved_aid = if let Some(ref aid) = agent_id {
                    Some(aid.0.clone())
                } else if let Some(ref target_name) = name {
                    let sessions = Sessions::new(&state.store);
                    match sessions.find_by_name(&c.project, target_name).await.ok().flatten() {
                        Some(row) => row.agent_id,
                        None => sessions
                            .find_by_name_any_project(target_name)
                            .await
                            .ok()
                            .flatten()
                            .and_then(|row| row.agent_id),
                    }
                } else {
                    None
                };
                if let Some(target_aid) = resolved_aid {
                    if let Err(err) = state
                        .plugin_runtime
                        .dispatch_inbox_handoff(json!({
                            "messageId": out.message_id.0,
                            "agentId": target_aid,
                            "fromName": c.name,
                            "scope": "dm",
                            "body": body_text,
                            "summary": summary_text,
                            "createdAtMs": nexus_common::now(),
                        }))
                        .await
                    {
                        tracing::warn!(
                            target: "nexus::delivery",
                            message_id = %out.message_id,
                            agent_id = %target_aid,
                            error = %err.message,
                            "identities inbox handoff failed; core transport retains message"
                        );
                    }
                }
            }
        }
        let mut should_wake_dm = true;
        if is_quiet_delivery {
            let target_row = if let Some(ref aid) = agent_id {
                Sessions::new(&state.store)
                    .find_by_agent_id(&aid.0)
                    .await
                    .ok()
                    .flatten()
            } else if let Some(ref target_name) = name {
                let sessions = Sessions::new(&state.store);
                match sessions.find_by_name(&c.project, target_name).await.ok().flatten() {
                    Some(row) => Some(row),
                    None => sessions
                        .find_by_name_any_project(target_name)
                        .await
                        .ok()
                        .flatten(),
                }
            } else {
                None
            };
            if let Some(row) = target_row {
                let away = nexus_store::repos::agent_away_status(
                    &state.store,
                    row.agent_id.as_deref(),
                    &row.session_id,
                )
                .await
                .unwrap_or(nexus_store::repos::AgentAwayStatus::Live);
                if matches!(
                    away,
                    nexus_store::repos::AgentAwayStatus::Away
                        | nexus_store::repos::AgentAwayStatus::Archived
                ) {
                    should_wake_dm = false;
                }
            }
        }
        if should_wake_dm {
            state.wake_dm_agent(name, agent_id, c.project.clone(), out.message_id.clone());
        }
    }
    if let Some(thread) = post_thread {
        crate::daemon::delivery_timeline::log_accepted_timed(
            &out.message_id.0,
            &c.name,
            &thread,
            "thread",
            accept_duration_ms,
        );
        let (post_body, post_mention) = match committed_content {
            Some((body, _, mention)) => (Some(body), mention),
            None => (None, Vec::new()),
        };
        state
            .wake_thread_agents_for_message(
                &thread,
                expected_thread_id.as_deref(),
                &c.project,
                &c.name,
                &out.message_id,
                post_body.as_deref(),
                &post_mention,
            )
            .await;
    }
    if let Some((target_name, target_agent_id)) = dm_availability_target {
        out.recipient_availability = resolve_dm_recipient_availability(
            state,
            c,
            target_name.as_deref(),
            target_agent_id.as_ref(),
            dm_from_script,
        )
        .await;
    }
    Ok(serde_json::to_value(out).unwrap())
}

const MAX_AVAILABILITY_NOTICE_KEYS: usize = 4_096;

fn availability_notice_cache(
) -> &'static std::sync::Mutex<std::collections::HashMap<(String, String), String>> {
    static CACHE: std::sync::OnceLock<
        std::sync::Mutex<std::collections::HashMap<(String, String), String>>,
    > = std::sync::OnceLock::new();
    CACHE.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
}

/// Clear cached availability-notice suppression state for a recipient when it recovers to
/// `online` or `busy`, so a subsequent pause generates a fresh notice even if no DM was sent
/// while the recipient was available.
pub(crate) fn clear_availability_notices_for_recipient(
    agent_id: Option<&str>,
    session_id: &str,
    name: Option<&str>,
) {
    let mut cache = availability_notice_cache()
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    cache.retain(|(_, recipient_key), _| {
        recipient_key != session_id
            && agent_id.is_none_or(|aid| recipient_key != aid)
            && name.is_none_or(|n| recipient_key != n)
    });
}

fn evaluate_availability_suppression(
    sender_key: &str,
    recipient_key: &str,
    pause_key: Option<&str>,
    from_script: bool,
) -> bool {
    let mut cache = availability_notice_cache()
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    let key = (sender_key.to_string(), recipient_key.to_string());
    let Some(pause) = pause_key else {
        cache.remove(&key);
        return false;
    };
    if from_script {
        return false;
    }
    if cache.get(&key).map(String::as_str) == Some(pause) {
        return true;
    }
    if cache.len() >= MAX_AVAILABILITY_NOTICE_KEYS {
        cache.clear();
    }
    cache.insert(key, pause.to_string());
    false
}

async fn resolve_dm_recipient_availability(
    state: &AppState,
    caller: &Caller,
    target_name: Option<&str>,
    target_agent_id: Option<&nexus_contracts::AgentId>,
    from_script: bool,
) -> Option<nexus_contracts::RecipientAvailability> {
    let sessions = Sessions::new(&state.store);
    let target_row = if let Some(aid) = target_agent_id {
        match sessions.find_by_agent_id(&aid.0).await {
            Ok(row) => row,
            Err(err) => {
                tracing::warn!(
                    target: "nexus::bus",
                    agent_id = %aid.0,
                    error = %err,
                    "failed to read recipient session availability by agent_id"
                );
                return None;
            }
        }
    } else if let Some(name) = target_name {
        match sessions.find_by_name(&caller.project, name).await {
            Ok(Some(row)) => Some(row),
            Ok(None) => match sessions.find_by_name_any_project(name).await {
                Ok(row) => row,
                Err(err) => {
                    tracing::warn!(
                        target: "nexus::bus",
                        recipient = name,
                        error = %err,
                        "failed to read recipient session availability across projects"
                    );
                    return None;
                }
            },
            Err(err) => {
                tracing::warn!(
                    target: "nexus::bus",
                    recipient = name,
                    project = %caller.project,
                    error = %err,
                    "failed to read recipient session availability by name"
                );
                return None;
            }
        }
    } else {
        None
    };

    let sender_key = caller
        .agent_id
        .as_ref()
        .map(|id| id.0.as_str())
        .unwrap_or(caller.session.0.as_str());

    let Some(row) = target_row else {
        let recipient_key = target_agent_id
            .map(|id| id.0.clone())
            .or_else(|| target_name.map(str::to_string))?;
        let suppressed = evaluate_availability_suppression(
            sender_key,
            &recipient_key,
            Some("stopped:"),
            from_script,
        );
        return Some(nexus_contracts::RecipientAvailability {
            name: target_name.map(str::to_string),
            state: "stopped".into(),
            until: None,
            from_script,
            suppressed,
        });
    };

    let recipient_key = row
        .agent_id
        .clone()
        .unwrap_or_else(|| row.session_id.0.clone());
    let display_name = row
        .name
        .clone()
        .or_else(|| target_name.map(str::to_string));

    let quota_info = crate::daemon::quota_exhausted::active_for_session(&row.session_id);
    let presence = row.presence.as_deref();
    let (avail_state, until) = if quota_info.is_some() || presence == Some("quota_exhausted") {
        ("quota_limit", quota_info.and_then(|q| q.reset_at))
    } else if presence == Some("offline") {
        ("stopped", None)
    } else if presence == Some("not_responding") {
        ("unreachable", None)
    } else {
        let _ = evaluate_availability_suppression(sender_key, &recipient_key, None, from_script);
        return None;
    };

    let pause_key = format!("{avail_state}:{}", until.as_deref().unwrap_or(""));
    let suppressed =
        evaluate_availability_suppression(sender_key, &recipient_key, Some(&pause_key), from_script);
    Some(nexus_contracts::RecipientAvailability {
        name: display_name,
        state: avail_state.into(),
        until,
        from_script,
        suppressed,
    })
}

pub async fn route_request(state: &AppState, caller: Option<Caller>, req: Request) -> Response {
    route_request_for_prompt_attempt(state, caller, req, None).await
}

pub(crate) async fn route_request_for_prompt_attempt(
    state: &AppState,
    caller: Option<Caller>,
    req: Request,
    attempt: Option<&crate::daemon::command_worker::PromptAttempt>,
) -> Response {
    route_request_with_sender_kind(state, caller, req, attempt, None).await
}

pub(crate) async fn route_request_with_sender_kind(
    state: &AppState,
    caller: Option<Caller>,
    req: Request,
    attempt: Option<&crate::daemon::command_worker::PromptAttempt>,
    sender_kind: Option<nexus_contracts::Kind>,
) -> Response {
    route_request_with_provenance(
        state,
        caller,
        req,
        attempt,
        nexus_contracts::VerifiedMessageProvenance {
            kind: sender_kind,
            via: None,
            node: None,
            plugin: None,
        },
    )
    .await
}

pub(crate) async fn route_request_with_provenance(
    state: &AppState,
    caller: Option<Caller>,
    mut req: Request,
    attempt: Option<&crate::daemon::command_worker::PromptAttempt>,
    provenance: nexus_contracts::VerifiedMessageProvenance,
) -> Response {
    let id = req.id.clone();
    // Strip envelope tracing IDs once at the router entry before any command parses its own fields.
    let explicit_action_id = req.params.as_mut().and_then(take_envelope_action_trace_ids);
    // Launch can descend through cold revival into native process setup. Do not stack
    // that path beneath the large general registry's poll frame. Both handlers remain
    // one awaited operation with the same borrowed owner/attempt and cancellation lifetime.
    let result = match req.method.as_str() {
        "launch" | "admin.spawn" => Box::pin(route_launch(state, &caller, &req)).await,
        "revive" => Box::pin(route_revive(state, &caller, &req)).await,
        "takeover" => Box::pin(route_takeover(state, &caller, &req)).await,
        "recoverySnapshot" | "recover" => Box::pin(route_recovery(state, &caller, &req)).await,
        "switchMode" => Box::pin(route_switch_mode(state, &caller, &req)).await,
        "restart" => Box::pin(route_restart(state, &caller, &req)).await,
        "applyLaunchConfig" => Box::pin(route_apply_launch_config(state, &caller, &req)).await,
        "stop" => {
            Box::pin(route_stop(
                state,
                &caller,
                &req,
                explicit_action_id.as_deref(),
            ))
            .await
        }
        "prompt" => Box::pin(route_prompt(state, &caller, &req, attempt)).await,
        "steer" => {
            Box::pin(route_steer(
                state,
                &caller,
                &req,
                attempt,
                explicit_action_id.as_deref(),
            ))
            .await
        }
        "interrupt" => {
            Box::pin(route_interrupt(
                state,
                &caller,
                &req,
                explicit_action_id.as_deref(),
            ))
            .await
        }
        "channels.list" => match require(&caller) {
            Ok(c) => {
                Box::pin(super::messaging_views::handle_channels_list(
                    state,
                    c,
                    req.params.as_ref(),
                ))
                .await
            }
            Err(e) => Err(e),
        },
        "thread.history" => match require(&caller) {
            Ok(c) => {
                Box::pin(super::messaging_views::handle_thread_history(
                    state,
                    c,
                    req.params.as_ref(),
                ))
                .await
            }
            Err(e) => Err(e),
        },
        "dm.history" => match require(&caller) {
            Ok(c) => {
                Box::pin(super::messaging_views::handle_dm_history(
                    state,
                    c,
                    req.params.as_ref(),
                ))
                .await
            }
            Err(e) => Err(e),
        },
        "dm.recency" => match require(&caller) {
            Ok(c) => {
                Box::pin(super::messaging_views::handle_dm_recency(
                    state,
                    c,
                    req.params.as_ref(),
                ))
                .await
            }
            Err(e) => Err(e),
        },
        "messages.read" => match require(&caller) {
            Ok(c) => {
                Box::pin(super::messaging_views::handle_messages_read(
                    state,
                    c,
                    req.params.as_ref(),
                ))
                .await
            }
            Err(e) => Err(e),
        },
        "messages.search" => match require(&caller) {
            Ok(c) => {
                Box::pin(super::messaging_views::handle_messages_search(
                    state,
                    c,
                    req.params.as_ref(),
                ))
                .await
            }
            Err(e) => Err(e),
        },
        "thread.metadata.get" => match require(&caller) {
            Ok(c) => {
                Box::pin(super::messaging_views::handle_thread_metadata_get(
                    state,
                    c,
                    req.params.as_ref(),
                ))
                .await
            }
            Err(e) => Err(e),
        },
        _ => {
            Box::pin(route_request_inner(
                state,
                &caller,
                &req,
                attempt,
                provenance,
                explicit_action_id.as_deref(),
            ))
            .await
        }
    };
    match result {
        Ok(resp_value) => ok(id, resp_value),
        Err(e) => err(id, e),
    }
}

/// Compatibility name for the pre-v0.1 internal request-router entry point.
///
/// New daemon code calls [`route_request`]. This alias preserves the existing Rust composition API
/// without retaining a second routing implementation or changing any CLI/wire method.
pub use route_request as dispatch;

/// Small launch dispatch frame shared by ordinary and admin ingress. Keep authorization
/// before parsing, and use the same AppState orchestration that owns registration and wakeup.
async fn route_launch(
    state: &AppState,
    caller: &Option<Caller>,
    req: &Request,
) -> Result<Value, RpcError> {
    let caller = if req.method == "admin.spawn" {
        require_admin_or_owner_peer(caller)?
    } else {
        require(caller)?
    };
    let request: SpawnRequest = parse(&req.params)?;
    if request.launch_config.is_some() && !is_privileged_agent(state, caller).await? {
        if super::device_authority::is_verified_device_caller(caller)
            || caller.agent_id.is_some()
            || caller.tier != nexus_contracts::Tier::Admin
            || (caller.session.0 == crate::local_operator::LOCAL_OPERATOR_SESSION_ID
                && !is_local_operator_caller(caller))
        {
            return Err(unauthorized(
                "launchConfig is restricted to owner operator launches",
            ));
        }
        let kind = authenticated_caller_kind(state, caller).await?;
        if !matches!(
            nexus_contracts::entity_kind::parse(&kind),
            Some((_, nexus_contracts::Kind::Human))
        ) {
            return Err(unauthorized(
                "launchConfig is restricted to owner operator launches",
            ));
        }
    }
    let out = state
        .launch_agent(request, &caller.project, Some(caller))
        .await
        .map_err(|error| contract_to_rpc(&error))?;
    Ok(serde_json::to_value(out).unwrap())
}

/// Exact-session resume is operator-only before payload parsing or target lookup. Native
/// identifiers and launch options are never accepted as substitutes for canonical identity.
async fn route_revive(
    state: &AppState,
    caller: &Option<Caller>,
    req: &Request,
) -> Result<Value, RpcError> {
    let request: nexus_contracts::ReviveRequest = if caller
        .as_ref()
        .is_some_and(super::device_authority::is_verified_device_caller)
    {
        let device_caller = caller.as_ref().expect("checked above");
        let request: nexus_contracts::ReviveRequest = parse(&req.params)?;
        if request.launch_config.is_some() {
            return Err(unauthorized(
                "launchConfig is restricted to owner operator resumes",
            ));
        }
        let session = Sessions::new(&state.store)
            .find_by_session_id(&request.session_id)
            .await
            .map_err(|e| contract_to_rpc(&e.to_contract_error()))?
            .ok_or_else(|| unauthorized("revive target session not found"))?;
        let agent_id = session
            .agent_id
            .as_deref()
            .ok_or_else(|| unauthorized("revive target session has no durable agent identity"))?;
        super::device_authority::recheck_verified_device_caller(
            &state.store,
            device_caller,
            agent_id,
            "operate",
            Some("resume"),
            nexus_common::now(),
        )
        .await
        .map_err(|e| contract_to_rpc(&e))?;
        request
    } else {
        let caller = require_admin_or_owner_peer(caller)?;
        let privileged_agent = is_privileged_agent(state, caller).await?;
        if !privileged_agent
            && (caller.agent_id.is_some()
                || (caller.session.0 == crate::local_operator::LOCAL_OPERATOR_SESSION_ID
                    && !is_local_operator_caller(caller)))
        {
            return Err(unauthorized("resume requires a verified human operator"));
        }
        let kind = authenticated_caller_kind(state, caller).await?;
        if !privileged_agent
            && !matches!(
                nexus_contracts::entity_kind::parse(&kind),
                Some((_, nexus_contracts::Kind::Human))
            )
        {
            return Err(unauthorized(
                "resume is an operator control; a human admin is required",
            ));
        }
        parse(&req.params)?
    };
    let response = state
        .resume_registered_session(&request.session_id, request.launch_config.as_ref())
        .await
        .map_err(|error| contract_to_rpc(&error))?;
    Ok(serde_json::to_value(response).unwrap())
}

/// Operator-triggered takeover of an external non-Nexus process holding a session's native
/// conversation, followed by immediate revival inside Nexus (T-1864).
async fn route_takeover(
    state: &AppState,
    caller: &Option<Caller>,
    req: &Request,
) -> Result<Value, RpcError> {
    require_operator_authority(state, caller, "takeover").await?;
    let request: nexus_contracts::ReviveRequest = parse(&req.params)?;
    let response = state
        .takeover_and_revive_session(&request.session_id)
        .await
        .map_err(|error| contract_to_rpc(&error))?;
    Ok(serde_json::to_value(response).unwrap())
}

/// Operator-controlled mechanism for optional, external recovery policy. Authorize before parse.
async fn route_recovery(
    state: &AppState,
    caller: &Option<Caller>,
    req: &Request,
) -> Result<Value, RpcError> {
    require_operator_authority(state, caller, "recovery").await?;
    if req.method == "recoverySnapshot" {
        let request: nexus_contracts::RecoverySnapshotRequest = parse(&req.params)?;
        let snapshot = state
            .recovery_snapshot(&request.session_id)
            .await
            .map_err(|error| contract_to_rpc(&error))?;
        Ok(serde_json::to_value(snapshot).unwrap())
    } else {
        let request: nexus_contracts::RecoverRequest = parse(&req.params)?;
        let response = state
            .recover_registered_session(request)
            .await
            .map_err(|error| contract_to_rpc(&error))?;
        Ok(serde_json::to_value(response).unwrap())
    }
}

/// Exact-session headed<->headless mode switch is operator-only before payload parsing or target
/// lookup. Native identifiers and launch options are never accepted as substitutes for canonical
/// identity.
async fn route_switch_mode(
    state: &AppState,
    caller: &Option<Caller>,
    req: &Request,
) -> Result<Value, RpcError> {
    let caller = require_admin_or_owner_peer(caller)?;
    let privileged_agent = is_privileged_agent(state, caller).await?;
    if !privileged_agent
        && (caller.agent_id.is_some()
            || (caller.session.0 == crate::local_operator::LOCAL_OPERATOR_SESSION_ID
                && !is_local_operator_caller(caller)))
    {
        return Err(unauthorized(
            "mode switch requires a verified human operator",
        ));
    }
    let kind = authenticated_caller_kind(state, caller).await?;
    if !privileged_agent
        && !matches!(
            nexus_contracts::entity_kind::parse(&kind),
            Some((_, nexus_contracts::Kind::Human))
        )
    {
        return Err(unauthorized(
            "mode switch is an operator control; a human admin is required",
        ));
    }
    let request: nexus_contracts::SwitchModeRequest = parse(&req.params)?;
    let response = state
        .switch_runtime_mode(request)
        .await
        .map_err(|error| contract_to_rpc(&error))?;
    Ok(serde_json::to_value(response).unwrap())
}

/// T-1296: a local admin-tier agent with its own credential (granted through the keyring).
async fn is_privileged_agent(state: &AppState, caller: &Caller) -> Result<bool, RpcError> {
    state
        .caller_is_admin_agent(caller)
        .await
        .map_err(|error| contract_to_rpc(&error))
}

/// Operator lifecycle controls (session restart, stop, recovery) admit a verified human admin or
/// (T-1296) a privileged agent, before payload parsing or target lookup.
async fn require_operator_authority<'a>(
    state: &AppState,
    caller: &'a Option<Caller>,
    action: &str,
) -> Result<&'a Caller, RpcError> {
    let caller = require_admin(caller)?;
    if is_privileged_agent(state, caller).await? {
        return Ok(caller);
    }
    if caller.agent_id.is_some()
        || (caller.session.0 == crate::local_operator::LOCAL_OPERATOR_SESSION_ID
            && !is_local_operator_caller(caller))
    {
        return Err(unauthorized(format!(
            "{action} requires a verified human operator"
        )));
    }
    let kind = authenticated_caller_kind(state, caller).await?;
    if !matches!(
        nexus_contracts::entity_kind::parse(&kind),
        Some((_, nexus_contracts::Kind::Human))
    ) {
        return Err(unauthorized(format!(
            "{action} is an operator control; a human admin is required"
        )));
    }
    Ok(caller)
}

/// Exact-session operator restart: the mode-switch machinery forced to cycle in the current mode.
async fn route_restart(
    state: &AppState,
    caller: &Option<Caller>,
    req: &Request,
) -> Result<Value, RpcError> {
    let actor = require_operator_authority(state, caller, "restart").await?;
    let request: nexus_contracts::RestartRequest = parse(&req.params)?;
    if request.launch_config.is_some()
        && caller
            .as_ref()
            .is_some_and(super::device_authority::is_verified_device_caller)
    {
        return Err(unauthorized(
            "launchConfig is restricted to owner operator restarts",
        ));
    }
    tracing::info!(
        target: "nexus::lifecycle",
        actor = %actor.name,
        actor_agent_id = actor.agent_id.as_ref().map(|a| a.0.as_str()).unwrap_or(""),
        actor_session_id = %actor.session.0,
        target_session_id = %request.session_id.0,
        now = request.now,
        detached = request.detached,
        "runtime restart requested"
    );
    if request.detached {
        let state_clone = state.clone();
        let sid = request.session_id.clone();
        let launch_cfg = request.launch_config.clone();
        let force_now = request.now;
        let caller_pid = request.caller_pid.filter(|&pid| pid > 1);
        let command_id = match &req.id {
            Some(nexus_contracts::RequestId::Str(id)) => id.trim().to_string(),
            Some(nexus_contracts::RequestId::Num(id)) => id.to_string(),
            None => String::new(),
        };
        if command_id.is_empty() {
            return Err(RpcError {
                code: nexus_contracts::codes::INVALID_PARAMS,
                message: "detached restart requires a durable command id".into(),
                data: None,
            });
        }
        let actor_name = actor.name.clone();
        tokio::spawn(async move {
            if !wait_for_detached_restart_barrier(&state_clone, &command_id, &sid, caller_pid).await
            {
                tracing::warn!(
                    target: "nexus::lifecycle",
                    actor = %actor_name,
                    target_session_id = %sid.0,
                    command_id = %command_id,
                    "detached runtime restart aborted before teardown: command did not complete or invoking CLI did not exit"
                );
                return;
            }
            if let Err(err) = state_clone
                .restart_runtime(&sid, launch_cfg.as_ref(), force_now)
                .await
            {
                tracing::warn!(
                    target: "nexus::lifecycle",
                    actor = %actor_name,
                    target_session_id = %sid.0,
                    error = %err.message,
                    "detached runtime restart failed"
                );
            }
        });
        return Ok(json!({
            "sessionId": request.session_id,
            "scheduled": true,
            "now": request.now,
        }));
    }
    let response = state
        .restart_runtime(&request.session_id, request.launch_config.as_ref(), request.now)
        .await
        .map_err(|error| contract_to_rpc(&error))?;
    Ok(serde_json::to_value(response).unwrap())
}

/// Apply or clear a session's resolved launch configuration and role artifacts without forcing a
/// restart. Restricted to verified local owner operators (device principals rejected).
async fn route_apply_launch_config(
    state: &AppState,
    caller: &Option<Caller>,
    req: &Request,
) -> Result<Value, RpcError> {
    require_operator_authority(state, caller, "apply launch config").await?;
    if caller
        .as_ref()
        .is_some_and(super::device_authority::is_verified_device_caller)
    {
        return Err(unauthorized(
            "launchConfig is restricted to owner operator sessions",
        ));
    }
    let request: nexus_contracts::ApplyLaunchConfigRequest = parse(&req.params)?;
    let response = state
        .apply_session_launch_config(&request.session_id, request.launch_config.as_ref())
        .await
        .map_err(|error| contract_to_rpc(&error))?;
    Ok(serde_json::to_value(response).unwrap())
}

/// Wait (bounded) until the detached restart's command intent succeeds (`done`) and the invoking
/// CLI process (when known and distinct from the runtime's own root PID) has exited before
/// starting runtime teardown. Returns `false` if the intent failed/cancelled/timed out or if the
/// invoking CLI is still alive past the exit budget.
pub async fn wait_for_detached_restart_barrier(
    state: &AppState,
    command_id: &str,
    target_session: &nexus_contracts::SessionId,
    caller_pid: Option<u32>,
) -> bool {
    wait_for_detached_restart_barrier_with_timeouts(
        state,
        command_id,
        target_session,
        caller_pid,
        std::time::Duration::from_secs(2),
        std::time::Duration::from_secs(5),
    )
    .await
}

#[doc(hidden)]
pub async fn wait_for_detached_restart_barrier_with_timeouts(
    state: &AppState,
    command_id: &str,
    target_session: &nexus_contracts::SessionId,
    caller_pid: Option<u32>,
    command_timeout: std::time::Duration,
    pid_exit_timeout: std::time::Duration,
) -> bool {
    if command_id.trim().is_empty() {
        return false;
    }
    let cmd_deadline = tokio::time::Instant::now() + command_timeout;
    loop {
        match nexus_store::repos::CommandIntents::new(&state.store)
            .get(command_id)
            .await
        {
            Ok(Some(row)) if row.status == "done" => break,
            Ok(Some(row)) if matches!(row.status.as_str(), "error" | "failed" | "cancelled") => {
                return false;
            }
            Ok(Some(_)) => {
                if tokio::time::Instant::now() >= cmd_deadline {
                    return false;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            Ok(None) => return false,
            Err(_) => return false,
        }
    }
    let Some(cli_pid) = caller_pid else {
        return true;
    };
    let runtime_pid = nexus_store::repos::AgentRuntimes::new(&state.store)
        .find_by_runtime_id(&target_session.0)
        .await
        .ok()
        .flatten()
        .and_then(|rt| rt.os_pid)
        .and_then(|pid| u32::try_from(pid).ok());
    if Some(cli_pid) == runtime_pid {
        return true;
    }
    let pid_deadline = tokio::time::Instant::now() + pid_exit_timeout;
    while nexus_common::process_ids::is_pid_alive(cli_pid) {
        if tokio::time::Instant::now() >= pid_deadline {
            return false;
        }
        tokio::time::sleep(std::time::Duration::from_millis(15)).await;
    }
    true
}

/// Exact-session operator stop: `admin.remove --kill` teardown that keeps grants and identity.
async fn route_stop(
    state: &AppState,
    caller: &Option<Caller>,
    req: &Request,
    explicit_action_id: Option<&str>,
) -> Result<Value, RpcError> {
    let action_id = resolved_action_id(explicit_action_id);
    let caller = require_operator_authority(state, caller, "stop")
        .await
        .map_err(|error| {
            let outcome = action_outcome_for_error(
                action_id.clone(),
                NonMessageActionCode::Stop,
                None,
                None,
                &error,
            );
            rpc_error_with_action_outcome(error, outcome)
        })?;
    let request: nexus_contracts::StopRequest = parse(&req.params)?;
    let session_agent_id = Sessions::new(&state.store)
        .find_by_session_id(&request.session_id)
        .await
        .ok()
        .flatten()
        .and_then(|r| r.agent_id);
    let response = state
        .stop_agent_session(caller, &request.session_id)
        .await
        .map_err(|error| {
            let rpc = contract_to_rpc(&error);
            let outcome = action_outcome_for_error(
                action_id.clone(),
                NonMessageActionCode::Stop,
                None,
                Some(request.session_id.clone()),
                &rpc,
            );
            rpc_error_with_action_outcome(rpc, outcome)
        })?;
    if state
        .plugin_runtime
        .has_enabled_point(crate::cli::plugin_registry::ExtensionPointKind::LifecycleTransition)
    {
        let _ = state
            .plugin_runtime
            .dispatch_lifecycle_transition(json!({
                "sessionId": request.session_id.0,
                "agentId": session_agent_id.as_deref().unwrap_or(&request.session_id.0),
                "state": "stopped",
                "to": "stopped",
                "exitReason": "operator_stop",
                "actionId": action_id,
            }))
            .await;
    }
    let outcome = ActionOutcome::done(action_id, NonMessageActionCode::Stop)
        .with_session(request.session_id);
    Ok(attach_action_outcome(
        serde_json::to_value(response).unwrap(),
        outcome,
    ))
}

#[inline(never)]
async fn route_prompt(
    state: &AppState,
    caller: &Option<Caller>,
    req: &Request,
    attempt: Option<&crate::daemon::command_worker::PromptAttempt>,
) -> Result<Value, RpcError> {
    let p = &req.params;
    let c = require(caller)?;
    if let Some(params) = p {
        nexus_contracts::prompt::validate_expected_session(params)
            .map_err(|error| contract_to_rpc(&error))?;
        nexus_contracts::PromptRequest::validate_supported_options(params)
            .map_err(|error| contract_to_rpc(&error))?;
    }
    let expected_runtime_id = extract_expected_runtime_id(p.as_ref())?;
    let r: nexus_contracts::PromptRequest = parse(p)?;
    let row = resolve_prompt_or_steer_row(
        state,
        c,
        r.agent_id.as_ref(),
        &r.name,
        r.expected_session_id.as_ref(),
        expected_runtime_id.as_deref(),
        &r.text,
        attempt,
    )
    .await?;
    let session = row.session_id.clone();
    if state.bound_process_exited(&session) {
        state.report_unhealthy_session(&session).await;
        return Err(contract_to_rpc(&ContractError {
            code: nexus_contracts::codes::PRECONDITION_FAILED,
            message: "The agent process exited. Resume the agent and retry the message.".into(),
        }));
    }
    if row.presence.as_deref() == Some("quota_exhausted")
        && !crate::daemon::quota_exhausted::has_active_timed_reset(&session)
    {
        crate::daemon::quota_exhausted::clear_for_next_message_retry(state, &session).await;
    }
    let timing = crate::daemon::prompt_timing::current();
    if let Some(timing) = timing.as_ref() {
        timing.set_target(&session.0, row.agent.as_deref().unwrap_or("unknown"));
    }
    let slash = prompt_slash_action(&row, &r.text).map_err(|e| contract_to_rpc(&e))?;
    let slash_command = slash.is_some();
    match slash {
        Some(PromptSlashAction::QueueModelSwitch(model)) => {
            if attempt.is_some() {
                return Err(text_control_error().into());
            }
            let agent_id = row
                .agent_id
                .ok_or_else(|| invalid_params("/model requires agentId"))?;
            return state
                .acp_session_call(
                    c,
                    super::services::acp_session::CallRequest {
                        agent_id,
                        expected_session_id: session.0.clone(),
                        method: nexus_contracts::headed_models::QUEUE_MODEL_SWITCH.to_owned(),
                        params: json!({"sessionId": session.0, "modelId": model}),
                    },
                )
                .await;
        }
        Some(PromptSlashAction::NativeCompact(instructions)) => {
            hold_compact_until_foreground_turn_ends(state, &session)?;
            state
                .prompt_entry_before_shutdown(
                    attempt,
                    state
                        .agent
                        .compact_with_instructions(&session, instructions.as_deref()),
                )
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            return Ok(serde_json::to_value(nexus_contracts::PromptResponse {
                delivered: true,
                session_id: Some(session.clone()),
            })
            .unwrap());
        }
        Some(PromptSlashAction::PromptVerbatim) | None => {}
    }
    let caller_kind = authenticated_caller_kind(state, c).await?;
    let prompt_client_message_id = r
        .client_message_id
        .as_deref()
        .map(str::trim)
        .filter(|id| !id.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| format!("nexus_prompt_{}", uuid::Uuid::new_v4().simple()));
    let accepted_event = WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: json!({
            "text": r.text,
            "clientMessageId": prompt_client_message_id,
            "name": c.name,
            "kind": caller_kind,
        }),
    };
    let tracked_command = attempt
        .and_then(|attempt| attempt.command_claim())
        .filter(|_| !slash_command)
        .filter(|_| {
            r.client_message_id
                .as_deref()
                .is_some_and(|id| !id.is_empty())
        });
    let native_text = r.text;
    let watch_text = native_text.clone();
    let watch_harness = row.agent.clone().unwrap_or_else(|| "unknown".into());
    let watch_agent_id = row.agent_id.clone();
    let watch_harness_sid = row.harness_session_id.clone();
    let watch_headed = row.transport.as_deref() != Some("acp");
    let watch_supervisor_proxy = state.has_attached_proxy_route(&session);
    // Capture pre-submit transcript baseline BEFORE writing so the watcher only examines
    // newly appended bytes and never false-matches prior turns (T-1786).
    let watch_baseline = state.delivery_confirmation.capture_transcript_baseline(
        state.nexus_home(),
        &watch_harness,
        &session.0,
        watch_harness_sid.as_deref(),
    );
    let captured_binding_epoch = nexus_store::repos::DaemonState::new(&state.store)
        .runtime_binding_epoch(&session.0)
        .await
        .ok()
        .filter(|epoch| !epoch.is_empty());
    let dispatch_fence = state.stop_fence().epoch(&session.0);
    let dispatch_started = nexus_common::now();
    if attempt.is_some_and(|a| a.allows_transport_acceptance())
        && row.transport.as_deref() == Some("acp")
    {
        let accepting = state.delivery_confirmation.begin_acceptance(&session.0);
        if let Err(error) = state
            .submit_prompt_for_acceptance(
                attempt,
                &session,
                native_text,
                std::sync::Arc::new(state.ws.clone()),
                accepted_event,
            )
            .await
        {
            if let Some(timing) = timing.as_ref() {
                timing.finish_and_log("error");
            }
            return Err(contract_to_rpc(&error));
        }
        state
            .delivery_confirmation
            .register_dispatch(
                state,
                &session.0,
                watch_agent_id.as_deref(),
                r.client_message_id.as_deref(),
                tracked_command,
                &watch_text,
                dispatch_started,
                captured_binding_epoch.as_deref(),
                super::delivery_confirmation::Correlation::Fifo,
                dispatch_fence,
            )
            .await;
        drop(accepting);
        state
            .delivery_confirmation
            .spawn_transcript_watch_if_needed(
                state.ws.clone(),
                state.nexus_home().to_string(),
                watch_harness,
                session.0.clone(),
                watch_agent_id,
                watch_harness_sid,
                false,
                watch_supervisor_proxy,
                watch_baseline,
                r.client_message_id.clone(),
                watch_text,
            );
        if let Some(timing) = timing.as_ref() {
            timing.finish_and_log("submitted");
        }
        return Ok(json!({
            "accepted": true,
            "receipt": "transport_written",
            "sessionId": session.0,
            "clientMessageId": r.client_message_id,
        }));
    }
    if state.agent.bus_delivery_held(&session) {
        if let Some(attempt) = attempt {
            attempt.mark_busy_deferred();
        }
        if let Some(timing) = timing.as_ref() {
            timing.finish_and_log("busy_deferred");
        }
        return Err(contract_to_rpc(&ContractError {
            code: nexus_contracts::codes::INTERNAL_ERROR,
            message: format!("{}; prompt deferred", nexus_pty::WAITING_ON_A_QUESTION),
        }));
    }
    let tracked =
        attempt
            .and_then(|attempt| attempt.command_claim())
            .map(|(command_id, attempts)| {
                std::sync::Arc::new(PromptDeliveryEvents {
                    tracker: std::sync::Arc::downgrade(&state.delivery_confirmation),
                    store: state.store.clone(),
                    events: state.ws.clone(),
                    pending: nexus_store::repos::daemon_state::PendingPromptReceipt {
                        command_id: command_id.clone(),
                        attempt: *attempts,
                        session: session.0.clone(),
                        harness: row.agent.clone().unwrap_or_else(|| "unknown".into()),
                        message_id: r.client_message_id.clone().unwrap_or_default(),
                    },
                    arm_pending: tracked_command.is_some(),
                    delivered: std::sync::atomic::AtomicBool::new(false),
                    interrupted: std::sync::atomic::AtomicBool::new(false),
                    settlement_lock: tokio::sync::Mutex::new(()),
                    timing: timing.clone(),
                })
            });
    let delivery: std::sync::Arc<dyn nexus_contracts::EventSink> = if let Some(tracked) = &tracked {
        if let Some(attempt) = attempt {
            attempt.track_tagged_input(tracked.clone());
        }
        tracked.clone()
    } else {
        std::sync::Arc::new(state.ws.clone())
    };
    let daemon_state = nexus_store::repos::DaemonState::new(&state.store);
    let captured_boot_epoch = daemon_state
        .boot_epoch()
        .await
        .ok()
        .flatten()
        .filter(|epoch| !epoch.is_empty());
    use nexus_contracts::OperatorPromptAdmission as Admission;
    let stop_fence_tripped = {
        let stop_fence = state.stop_fence().clone();
        let fence_claim = attempt.and_then(|attempt| attempt.stop_fence().cloned());
        move || {
            fence_claim.as_ref().is_some_and(|(session_id, epoch)| {
                stop_fence.was_interrupted_since(session_id, *epoch)
            })
        }
    };
    let restart_fence_deferred = {
        let stop_fence = state.stop_fence().clone();
        let fence_claim = attempt.and_then(|attempt| attempt.stop_fence().cloned());
        move || {
            fence_claim.as_ref().is_some_and(|(session_id, epoch)| {
                stop_fence.should_defer_for_restart(session_id, *epoch)
            })
        }
    };
    if restart_fence_deferred() {
        return Err(contract_to_rpc(&ContractError {
            code: nexus_contracts::codes::PRECONDITION_FAILED,
            message: nexus_pty::headed_pre_entry_deferred_error("runtime restart in progress"),
        }));
    }
    if stop_fence_tripped() {
        settle_tracked_interrupted(&tracked, &session, &prompt_client_message_id)
            .await
            .map_err(|error| {
                contract_to_rpc(&ContractError {
                    code: nexus_contracts::codes::INTERNAL_ERROR,
                    message: format!("failed to persist interrupted prompt settlement: {error}"),
                })
            })?;
        if let Some(attempt) = attempt {
            attempt.mark_interrupted_settled();
        }
        if let Some(timing) = timing.as_ref() {
            timing.finish_and_log("interrupted");
        }
        return Err(contract_to_rpc(&ContractError {
            code: -32004,
            message: "prompt interrupted before reply".into(),
        }));
    }
    if attempt.is_some()
        && !state.agent.admits_operator_prompt_while_busy(&session)
        && state.agent.active_turn_sessions().contains(&session)
    {
        if let Some(attempt) = attempt {
            attempt.mark_busy_deferred();
        }
        if let Some(timing) = timing.as_ref() {
            timing.finish_and_log("busy_deferred");
        }
        return Err(contract_to_rpc(&ContractError {
            code: nexus_contracts::codes::INTERNAL_ERROR,
            message: nexus_pty::headed_pre_entry_deferred_error(
                "native turn is active; operator prompt deferred",
            ),
        }));
    }
    let headed_claude = watch_headed && watch_harness == "claude" && tracked_command.is_some();
    if watch_headed {
        // The proxy or the recording can see this message while the terminal still waits for its
        // own sign, so it is made known before anything is typed.
        if let Some(id) = r.client_message_id.as_deref().filter(|id| {
            state
                .delivery_confirmation
                .is_delivery_confirmed_or_in_context(&session.0, id)
        }) {
            tracing::warn!(target: "nexus::delivery", event = "delivery.retype.refused",
                session_id = %session.0, client_message_id = id,
                "the harness already has this message; it is not typed again");
            return Ok(serde_json::to_value(nexus_contracts::PromptResponse {
                delivered: true,
                session_id: Some(session),
            })
            .unwrap());
        }
        state.delivery_confirmation.expect_typed(
            &session.0,
            &native_text,
            r.client_message_id.as_deref(),
        );
        if headed_claude {
            state
                .delivery_confirmation
                .register_dispatch(
                    state,
                    &session.0,
                    watch_agent_id.as_deref(),
                    r.client_message_id.as_deref(),
                    tracked_command,
                    &watch_text,
                    dispatch_started,
                    captured_binding_epoch.as_deref(),
                    super::delivery_confirmation::Correlation::SingleClaude,
                    dispatch_fence,
                )
                .await;
        }
    }
    let _acceptance =
        headed_claude.then(|| state.delivery_confirmation.begin_acceptance(&session.0));
    let admission = state
        .prompt_entry_before_shutdown(attempt, async {
            if restart_fence_deferred() {
                return Err(ContractError {
                    code: nexus_contracts::codes::PRECONDITION_FAILED,
                    message: nexus_pty::headed_pre_entry_deferred_error(
                        "runtime restart in progress",
                    ),
                });
            }
            if stop_fence_tripped() {
                return Err(ContractError {
                    code: -32004,
                    message: crate::daemon::input_priority::PRE_WRITE_INTERRUPTED_ERROR.into(),
                });
            }
            if let Some(tracked) = tracked.as_ref().filter(|tracked| tracked.is_armed()) {
                tracked
                    .pending
                    .arm(&state.store)
                    .await
                    .map_err(|error| ContractError {
                        code: nexus_contracts::codes::INTERNAL_ERROR,
                        message: nexus_pty::headed_pre_entry_deferred_error(format!(
                            "could not persist the native input fence: {error}"
                        )),
                    })?;
            }
            state
                .agent
                .admit_operator_prompt(&session, native_text, delivery.clone(), accepted_event)
                .await
        })
        .await;
    let receipt = match admission {
        Ok(Admission::NativeQueued) => {
            if tracked
                .as_ref()
                .is_some_and(|tracked| tracked.was_delivered())
            {
                None
            } else {
                Some("native_queued")
            }
        }
        Ok(Admission::Written) => {
            if tracked
                .as_ref()
                .is_some_and(|tracked| tracked.was_delivered())
            {
                None
            } else {
                Some("transport_written")
            }
        }
        Ok(Admission::Submitted) => {
            if let Some(tracked) = tracked.as_ref().filter(|tracked| tracked.is_armed()) {
                tracked.clear_pending().await;
            }
            if let Some(timing) = timing.as_ref() {
                timing.finish_and_log("submitted");
            }
            None
        }
        Err(error)
            if error.message == crate::daemon::input_priority::PRE_WRITE_INTERRUPTED_ERROR
                || tracked
                    .as_ref()
                    .is_some_and(|tracked| tracked.was_interrupted())
                || attempt.is_some_and(|attempt| attempt.was_interrupted_settled()) =>
        {
            if !tracked
                .as_ref()
                .is_some_and(|tracked| tracked.was_interrupted())
            {
                settle_tracked_interrupted(&tracked, &session, &prompt_client_message_id)
                    .await
                    .map_err(|err| {
                        contract_to_rpc(&ContractError {
                            code: nexus_contracts::codes::INTERNAL_ERROR,
                            message: format!(
                                "failed to persist interrupted prompt settlement: {err}"
                            ),
                        })
                    })?;
                if let Some(attempt) = attempt {
                    attempt.mark_interrupted_settled();
                }
            }
            if let Some(timing) = timing.as_ref() {
                timing.finish_and_log("interrupted");
            }
            return Err(contract_to_rpc(&ContractError {
                code: -32004,
                message: "prompt interrupted before reply".into(),
            }));
        }
        Err(error)
            if tracked_command.is_some()
                && attempt.is_some_and(|attempt| attempt.entered())
                && (error.code == nexus_contracts::codes::DELIVERY_UNCERTAIN
                    || error.message.starts_with("headed_delivery_uncertain:")) =>
        {
            delivery.input_delivery_unknown(&error.message).await;
            if let Some(timing) = timing.as_ref() {
                timing.finish_and_log("delivery_uncertain");
            }
            Some("transport_written")
        }
        Err(error) => {
            if let Some(tracked) = tracked.as_ref().filter(|tracked| tracked.is_armed()) {
                tracked.clear_pending().await;
            }
            if let Some(timing) = timing.as_ref() {
                timing.finish_and_log("error");
            }
            return Err(contract_to_rpc(&error));
        }
    };
    if receipt.is_some() {
        // Serialize registration with receipt and interrupt callbacks, including early ones.
        let _guard = if let Some(t) = &tracked {
            Some(t.settlement_lock.lock().await)
        } else {
            None
        };
        if !tracked
            .as_ref()
            .is_some_and(|t| t.was_delivered() || t.was_interrupted())
        {
            state
                .delivery_confirmation
                .register_dispatch(
                    state,
                    &session.0,
                    watch_agent_id.as_deref(),
                    r.client_message_id.as_deref(),
                    tracked_command,
                    &watch_text,
                    dispatch_started,
                    captured_binding_epoch.as_deref(),
                    if headed_claude {
                        super::delivery_confirmation::Correlation::SingleClaude
                    } else {
                        super::delivery_confirmation::Correlation::ExplicitOnly
                    },
                    dispatch_fence,
                )
                .await;
        }
    }
    state
        .delivery_confirmation
        .spawn_transcript_watch_if_needed(
            state.ws.clone(),
            state.nexus_home().to_string(),
            watch_harness,
            session.0.clone(),
            watch_agent_id,
            watch_harness_sid,
            watch_headed,
            watch_supervisor_proxy,
            watch_baseline,
            r.client_message_id.clone(),
            watch_text,
        );
    if let Some(receipt) = receipt {
        let mut payload = json!({
            "delivered": false,
            "accepted": true,
            "receipt": receipt,
            "sessionId": session.0,
            "clientMessageId": r.client_message_id,
        });
        if let Some(epoch) = captured_boot_epoch {
            payload["bootEpoch"] = json!(epoch);
        }
        if let Some(epoch) = captured_binding_epoch {
            payload["bindingEpoch"] = json!(epoch);
        }
        return Ok(payload);
    }
    Ok(serde_json::to_value(nexus_contracts::PromptResponse {
        delivered: true,
        session_id: Some(session),
    })
    .unwrap())
}

async fn settle_tracked_interrupted(
    tracked: &Option<std::sync::Arc<PromptDeliveryEvents>>,
    session: &nexus_contracts::SessionId,
    client_message_id: &str,
) -> Result<(), String> {
    let Some(tracked) = tracked.as_ref() else {
        return Ok(());
    };
    tracked
        .settle_pre_write_interrupted(
            WsEvent::AgentUpdate {
                session_id: session.clone(),
                kind: AgentUpdateKind::TurnEnd,
                data: json!({
                    "status": "interrupted",
                    "reason": "interrupted",
                    "clientMessageId": client_message_id,
                }),
            },
            "prompt interrupted before reply",
        )
        .await
}

#[inline(never)]
async fn route_steer(
    state: &AppState,
    caller: &Option<Caller>,
    req: &Request,
    attempt: Option<&crate::daemon::command_worker::PromptAttempt>,
    explicit_action_id: Option<&str>,
) -> Result<Value, RpcError> {
    let p = &req.params;
    let action_id = resolved_action_id(explicit_action_id);
    let c = require(caller)?;
    if let Some(params) = p {
        nexus_contracts::prompt::validate_expected_session(params)
            .map_err(|error| contract_to_rpc(&error))?;
        nexus_contracts::PromptRequest::validate_supported_options(params)
            .map_err(|error| contract_to_rpc(&error))?;
    }
    let expected_runtime_id = extract_expected_runtime_id(p.as_ref())?;
    let r: SteerRequest = parse(p)?;
    let row = resolve_prompt_or_steer_row(
        state,
        c,
        r.agent_id.as_ref(),
        &r.name,
        r.expected_session_id.as_ref(),
        expected_runtime_id.as_deref(),
        &r.text,
        None,
    )
    .await?;
    let session = row.session_id.clone();
    if is_model_switch(&r.text) && has_headed_model_switch(&row) {
        return Err(text_control_error().into());
    }
    let caller_kind = authenticated_caller_kind(state, c).await?;
    let steer_client_message_id = r
        .client_message_id
        .as_deref()
        .map(str::trim)
        .filter(|id| !id.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| format!("nexus_steer_{}", uuid::Uuid::new_v4().simple()));
    let steer_watch_harness = row.agent.clone().unwrap_or_else(|| "unknown".into());
    let steer_watch_agent_id = row.agent_id.clone();
    let steer_watch_harness_sid = row.harness_session_id.clone();
    let steer_watch_headed = row.transport.as_deref() != Some("acp");
    let steer_watch_supervisor_proxy = state.has_attached_proxy_route(&session);
    let steer_watch_baseline = state.delivery_confirmation.capture_transcript_baseline(
        state.nexus_home(),
        &steer_watch_harness,
        &session.0,
        steer_watch_harness_sid.as_deref(),
    );
    let steer_watch_text = r.text.clone();
    let mut response = match state
        .prompt_entry_before_shutdown(
            attempt,
            state.agent.steer_observed(
                &session,
                r.text.clone(),
                std::sync::Arc::new(state.ws.clone()),
                WsEvent::AgentUpdate {
                    session_id: session.clone(),
                    kind: AgentUpdateKind::UserInput,
                    data: json!({
                        "text": r.text,
                        "clientMessageId": steer_client_message_id,
                        "source": "steer",
                        "name": c.name,
                        "kind": caller_kind,
                    }),
                },
            ),
        )
        .await
    {
        Ok(response) => response,
        Err(error) => {
            if error.code == nexus_contracts::codes::ACTIVE_TURN_REQUIRED {
                // T-1789: Steer proved no active turn exists. Clear any stale foreground busy /
                // turn-active state immediately so Gateway and Lens settle to idle cleanly.
                tracing::info!(
                    session_id = %session.0,
                    error = %error.message,
                    "steer rejected with ACTIVE_TURN_REQUIRED; clearing stale foreground busy state"
                );
                let obs = state.agent.observe_turn(&session);
                if obs.state != nexus_contracts::TurnState::NativeOpen {
                    if let Some(publisher) = state.ws.gateway_stream_publisher() {
                        let published = if obs.state == nexus_contracts::TurnState::VerifiedIdle {
                            obs
                        } else {
                            let mut idle_obs = obs;
                            idle_obs.state = nexus_contracts::TurnState::VerifiedIdle;
                            if let Some(stamp) = idle_obs.stamp.as_mut() {
                                stamp.revision = stamp.revision.saturating_add(1);
                            }
                            idle_obs
                        };
                        publisher.publish_turn_observation(&session.0, published);
                    }
                    state
                        .ws
                        .confirm_foreground_turn_idle(&session, Some("steer_no_active_turn"))
                        .await;
                }
                let outcome = ActionOutcome::refused(
                    action_id.clone(),
                    NonMessageActionCode::Steer,
                    "No active turn to steer; send it as a new message instead.",
                )
                .with_session(session.clone());
                return Err(rpc_error_with_action_outcome(
                    contract_to_rpc(&error),
                    outcome,
                ));
            }
            let rpc = contract_to_rpc(&error);
            let outcome = action_outcome_for_error(
                action_id.clone(),
                NonMessageActionCode::Steer,
                None,
                Some(session.clone()),
                &rpc,
            );
            return Err(rpc_error_with_action_outcome(rpc, outcome));
        }
    };
    state
        .delivery_confirmation
        .spawn_transcript_watch_if_needed(
            state.ws.clone(),
            state.nexus_home().to_string(),
            steer_watch_harness,
            session.0.clone(),
            steer_watch_agent_id,
            steer_watch_harness_sid,
            steer_watch_headed,
            steer_watch_supervisor_proxy,
            steer_watch_baseline,
            Some(steer_client_message_id),
            steer_watch_text,
        );
    response.session_id = Some(session.clone());
    let outcome = ActionOutcome::done(action_id, NonMessageActionCode::Steer).with_session(session);
    Ok(attach_action_outcome(
        serde_json::to_value(response).unwrap(),
        outcome,
    ))
}

#[inline(never)]
async fn route_interrupt(
    state: &AppState,
    caller: &Option<Caller>,
    req: &Request,
    explicit_action_id: Option<&str>,
) -> Result<Value, RpcError> {
    let p = &req.params;
    let _action_id = resolved_action_id(explicit_action_id);
    let c = require(caller)?;
    if let Some(params) = p {
        nexus_contracts::prompt::validate_expected_session(params)
            .map_err(|error| contract_to_rpc(&error))?;
    }
    let expected_runtime_id = extract_expected_runtime_id(p.as_ref())?;
    let r: InterruptRequest = parse(p)?;
    let session = resolve_session_dispatch_target(
        state,
        c,
        r.agent_id.as_ref(),
        &r.name,
        r.expected_session_id.as_ref(),
        expected_runtime_id.as_deref(),
    )
    .await?;
    let target_row = prompt_target_row_by_session(state, &session).await?;
    let request_fallback = serde_json::to_string(&req.id).unwrap_or_default();
    let diagnostic = super::app::stop_observation::StopDiagnostic::with_action_id(
        &session,
        explicit_action_id,
        r.client_message_id.as_deref().unwrap_or(&request_fallback),
    );
    let action_id = diagnostic.stop_id.clone();
    diagnostic.record("stop.dispatch");
    let cancelled_now = nexus_common::now();
    let _stop_guard = {
        let _claim_and_ingress_fence = state.store.write_lock().lock_owned().await;
        let guard = state.begin_session_stop_with_identity(
            &session.0,
            target_row.agent_id.as_deref(),
            target_row.name.as_deref(),
        );
        nexus_store::repos::CommandIntents::new(&state.store)
            .cancel_pending_prompts_for_session_under_write_lock(&session.0, cancelled_now)
            .await
            .map_err(|error| contract_to_rpc(&error.to_contract_error()))?;
        guard
    };
    let expected_stop_turn_id = state.ws.active_foreground_turn_id(&session);
    state
        .ws
        .mark_foreground_stop_requested(&session, expected_stop_turn_id.as_deref());
    let obs = state.agent.observe_turn(&session);
    if obs.state == nexus_contracts::TurnState::VerifiedIdle {
        diagnostic.record("stop.already_idle");
        if let Some(publisher) = state.ws.gateway_stream_publisher() {
            publisher.publish_turn_observation_with_stop_id(
                &session.0,
                obs,
                Some(diagnostic.stop_id.clone()),
            );
        }
        state
            .ws
            .confirm_foreground_turn_idle_for_turn(
                &session,
                expected_stop_turn_id.as_deref(),
                Some("interrupted"),
            )
            .await;
        let outcome = ActionOutcome::done(action_id, NonMessageActionCode::Stop)
            .with_reason("Already idle; no active turn to stop.")
            .with_session(session.clone());
        return Ok(attach_action_outcome(
            serde_json::to_value(InterruptResponse {
                interrupted: false,
                held: Some(true),
                reason: Some("idle".into()),
                session_id: Some(session),
                turn_id: None,
                turn_origin: None,
            })
            .unwrap(),
            outcome,
        ));
    }
    if state.has_pending_stop_observation(&session) {
        // Retry while a cancel observation is actively pending must be idempotent rather
        // than fanning out duplicate interrupts.
        diagnostic.record("stop.cancel_already_pending");
        let outcome = ActionOutcome::done(action_id, NonMessageActionCode::Stop)
            .with_reason("Stop is already in progress for this session.")
            .with_session(session.clone());
        return Ok(attach_action_outcome(
            serde_json::to_value(InterruptResponse {
                interrupted: false,
                held: Some(true),
                reason: Some("cancel_pending".into()),
                session_id: Some(session),
                turn_id: obs.turn_id.clone(),
                turn_origin: obs.turn_origin,
            })
            .unwrap(),
            outcome,
        ));
    }
    if !state.allow_interrupt_now(&session) {
        diagnostic.record("stop.repeat_cooldown");
        let outcome = ActionOutcome::refused(
            action_id,
            NonMessageActionCode::Stop,
            "Stop was just sent; wait a moment before repeating.",
        )
        .with_session(session.clone());
        return Ok(attach_action_outcome(
            serde_json::to_value(InterruptResponse {
                interrupted: false,
                held: Some(true),
                reason: Some("repeat_cooldown".into()),
                session_id: Some(session),
                turn_id: obs.turn_id.clone(),
                turn_origin: obs.turn_origin,
            })
            .unwrap(),
            outcome,
        ));
    }
    let observation_watch = state.begin_fast_stop_observation(&session, &obs, &diagnostic);
    let span =
        tracing::info_span!("explicit_stop", stop_id=%diagnostic.stop_id, session_id=%session.0);
    use tracing::Instrument;
    if let Err(error) = super::app::stop_observation::with_stop_diagnostic(
        diagnostic.clone(),
        // Keep native queued-input keys under the existing send-now operator policy.
        // Every Stop still uses native settlement; non-operator callers gain no key.
        state
            .agent
            .stop_active_turn(
                &session,
                if is_local_operator_caller(c) || is_privileged_agent(state, c).await? {
                    nexus_contracts::ports::StopMode::DeliverQueued
                } else {
                    nexus_contracts::ports::StopMode::InterruptOnly
                },
            )
            .instrument(span),
    )
    .await
    {
        // T-1789: Always log the raw adapter error so Stop failures are diagnosable.
        tracing::warn!(
            target: "nexus::stop_timing",
            phase = "stop.adapter_error",
            stop_id = %diagnostic.stop_id,
            session_id = %session.0,
            code = error.code,
            error = %error.message,
            "explicit Stop adapter call returned error"
        );
        diagnostic.record("stop.adapter_error");

        // T-1789: A cancel error followed by the turn ending within the settle window is Stopped,
        // never a false failure. Check immediately and, while the session is still live, poll
        // briefly for `VerifiedIdle` before reporting an error.
        let mut post_obs = state.agent.observe_turn(&session);
        let non_recoverable_code = matches!(
            error.code,
            nexus_contracts::codes::NOT_FOUND
                | nexus_contracts::codes::INVALID_PARAMS
                | nexus_contracts::codes::FORBIDDEN
                | nexus_contracts::codes::UNAUTHORIZED
        );
        if post_obs.state != nexus_contracts::TurnState::VerifiedIdle
            && post_obs.state != nexus_contracts::TurnState::Unavailable
            && !non_recoverable_code
        {
            state.agent.request_fast_turn_observation(&session);
            let deadline = tokio::time::Instant::now() + state.stop_error_settle_window();
            while tokio::time::Instant::now() < deadline {
                if state.acp_channel_shutdown.is_cancelled() {
                    break;
                }
                tokio::time::sleep(super::app::stop_observation::STOP_ERROR_SETTLE_POLL).await;
                post_obs = state.agent.observe_turn(&session);
                if matches!(
                    post_obs.state,
                    nexus_contracts::TurnState::VerifiedIdle
                        | nexus_contracts::TurnState::Unavailable
                ) {
                    break;
                }
            }
        }
        if post_obs.state == nexus_contracts::TurnState::VerifiedIdle {
            tracing::info!(
                target: "nexus::stop_timing",
                phase = "stop.adapter_error_settled_idle",
                stop_id = %diagnostic.stop_id,
                session_id = %session.0,
                error = %error.message,
                "explicit Stop adapter error followed by VerifiedIdle; treating turn as Stopped"
            );
            diagnostic.record("stop.already_idle");
            if let Some(publisher) = state.ws.gateway_stream_publisher() {
                publisher.publish_turn_observation_with_stop_id(
                    &session.0,
                    post_obs,
                    Some(diagnostic.stop_id.clone()),
                );
            }
            state
                .ws
                .confirm_foreground_turn_idle_for_turn(
                    &session,
                    expected_stop_turn_id.as_deref(),
                    Some("interrupted"),
                )
                .await;
            let outcome = ActionOutcome::done(action_id, NonMessageActionCode::Stop)
                .with_session(session.clone());
            return Ok(attach_action_outcome(
                serde_json::to_value(InterruptResponse {
                    interrupted: true,
                    held: None,
                    reason: Some("idle".into()),
                    session_id: Some(session),
                    turn_id: obs.turn_id.clone(),
                    turn_origin: obs.turn_origin,
                })
                .unwrap(),
                outcome,
            ));
        }
        // Turn is genuinely still running (or binding moved / lane locked): refund cooldown and
        // surface the real adapter error.
        state.refund_interrupt(&session);
        let rpc = contract_to_rpc(&error);
        let outcome = action_outcome_for_error(
            action_id,
            NonMessageActionCode::Stop,
            None,
            Some(session),
            &rpc,
        );
        return Err(rpc_error_with_action_outcome(rpc, outcome));
    }
    let post_obs = state.agent.observe_turn(&session);
    if post_obs.state == nexus_contracts::TurnState::VerifiedIdle {
        diagnostic.record("stop.already_idle");
        if let Some(publisher) = state.ws.gateway_stream_publisher() {
            publisher.publish_turn_observation_with_stop_id(
                &session.0,
                post_obs,
                Some(diagnostic.stop_id.clone()),
            );
        }
        state
            .ws
            .confirm_foreground_turn_idle_for_turn(
                &session,
                expected_stop_turn_id.as_deref(),
                Some("interrupted"),
            )
            .await;
        let was_active = obs.state == nexus_contracts::TurnState::NativeOpen;
        let mut outcome = ActionOutcome::done(action_id, NonMessageActionCode::Stop)
            .with_session(session.clone());
        if !was_active {
            outcome = outcome.with_reason("Already idle; no active turn to stop.");
        }
        return Ok(attach_action_outcome(
            serde_json::to_value(InterruptResponse {
                interrupted: was_active,
                held: if was_active { None } else { Some(true) },
                reason: Some("idle".into()),
                session_id: Some(session),
                turn_id: obs.turn_id.clone(),
                turn_origin: obs.turn_origin,
            })
            .unwrap(),
            outcome,
        ));
    }
    diagnostic.record("stop.adapter_acknowledged");
    observation_watch.retain();
    let outcome = ActionOutcome::done(action_id, NonMessageActionCode::Stop)
        .with_session(session.clone());
    Ok(attach_action_outcome(
        serde_json::to_value(InterruptResponse {
            interrupted: true,
            held: None,
            reason: None,
            session_id: Some(session),
            turn_id: obs.turn_id,
            turn_origin: obs.turn_origin,
        })
        .unwrap(),
        outcome,
    ))
}

/// Inner registry: returns the success `Value` or an `RpcError`. Splitting it keeps the `match`
/// arms terse (each ends in a serialized success value).
async fn route_request_inner(
    state: &AppState,
    caller: &Option<Caller>,
    req: &Request,
    _attempt: Option<&crate::daemon::command_worker::PromptAttempt>,
    provenance: nexus_contracts::VerifiedMessageProvenance,
    explicit_action_id: Option<&str>,
) -> Result<Value, RpcError> {
    let p = &req.params;
    match req.method.as_str() {
        // ---- Unauthenticated ----
        "register" => {
            let r: RegisterRequest = parse(p)?;
            let project = r.project.clone();
            let name = r.name.clone();
            let harness = r.harness.as_str().to_string();
            let cwd = r.cwd.clone();
            let out = state
                .identity
                .register(r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            // If an identities / lifecycle.transition plugin is active, materialize its
            // session & directory rows synchronously before `nexus register` returns so
            // Gateway identity lookups see the freshly registered agent session immediately.
            if let Some(agent_id) = out.agent_id.as_ref() {
                let _ = state
                    .plugin_manager
                    .ensure_boot_migrations_ready(std::time::Duration::from_secs(10))
                    .await;
                if state.plugin_runtime.has_enabled_point(
                    crate::cli::plugin_registry::ExtensionPointKind::LifecycleTransition,
                ) {
                    if let Err(err) = state
                        .plugin_runtime
                        .dispatch_lifecycle_transition(serde_json::json!({
                            "sessionId": out.session_id.0,
                            "agentId": agent_id.0,
                            "name": name.as_deref().unwrap_or(agent_id.0.as_str()),
                            "harness": harness,
                            "cwd": cwd,
                            "mode": "headless",
                            "state": "active",
                            "to": "active",
                        }))
                        .await
                    {
                        tracing::warn!(
                            agent_id = %agent_id.0,
                            session_id = %out.session_id.0,
                            error = %err,
                            "register: lifecycle.transition dispatch to identities plugin failed"
                        );
                    }
                }
            }
            // Stand up the per-agent idle loop so any registered agent is wakeable by a dm
            // (spec: "idle loop stood up"). Idempotent across resume/re-register.
            if let Some(name) = name.as_deref() {
                state.ensure_agent_loop(&project, name).await;
            }
            Ok(serde_json::to_value(out).unwrap())
        }
        "notify" => {
            // Direct registry dispatch is never a public trust boundary. The store-backed command
            // worker owns signed-envelope verification; a bare RPC-shaped notify is recorded as
            // unverified and dropped without touching an agent path.
            let r: NotifyRequest = parse(p)?;
            let out = state
                .notify
                .ingest(r, false)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            // Wake routed notification recipients unless they are archived; direct routed
            // notifications create pending `in_flight` rows that need delivery.
            if !state.is_startup_revive_degraded() {
                for name in &out.routed_to {
                    if let Ok(Some(row)) = Sessions::new(&state.store)
                        .find_by_name_any_project(name)
                        .await
                    {
                        let away = nexus_store::repos::agent_away_status(
                            &state.store,
                            row.agent_id.as_deref(),
                            &row.session_id,
                        )
                        .await
                        .unwrap_or(nexus_store::repos::AgentAwayStatus::Live);
                        if matches!(away, nexus_store::repos::AgentAwayStatus::Archived) {
                            continue;
                        }
                    }
                    let _ = state.ensure_alive(name, "default").await;
                }
            }
            Ok(serde_json::to_value(out).unwrap())
        }

        // ---- Identity (authenticated) ----
        "plugin.status" => {
            let caller = require(caller)?;
            let request: nexus_contracts::ProxyStatusRequest = parse(p)?;
            let out = super::proxy_control::discovery::inspect(state, caller, request)
                .await
                .map_err(|error| contract_to_rpc(&error))?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "whoami" => {
            let c = require(caller)?;
            let out = state
                .identity
                .whoami(c)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "identities.list" => {
            let c = require(caller)?;
            let r: nexus_contracts::LocalIdentityListRequest = parse(p)?;
            let out = nexus_bus::name_resolver::list(&state.store, c, r)
                .await
                .map_err(|e| contract_to_rpc(&e.to_contract_error()))?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "identities.resolve" => {
            let c = require(caller)?;
            let r: nexus_contracts::ResolveRequest = parse(p)?;
            let out = nexus_bus::name_resolver::resolve(&state.store, c, r)
                .await
                .map_err(|e| contract_to_rpc(&e.to_contract_error()))?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "owner.profile.get" => {
            let c = require(caller)?;
            if !state
                .identity_admin
                .caller_is_local_operator(c)
                .await
                .map_err(|e| contract_to_rpc(&e))?
            {
                return Err(contract_to_rpc(
                    &NexusError::Forbidden("owner profile is operator-only".into())
                        .to_contract_error(),
                ));
            }
            // Single consistent joined read so owner identity, profile, metadata, and revision
            // always come from the same database snapshot.
            let mut rows = state
                .store
                .identity_conn()
                .query(
                    "SELECT a.agent_id, a.name, a.metadata_json, COALESCE(a.metadata_revision, 0), \
                            p.email, p.share_email_with_peers, p.updated_at_ms \
                     FROM agents a \
                     LEFT JOIN owner_profile p ON p.owner_id = a.agent_id \
                     WHERE a.agent_id LIKE 'h_%' AND a.role = 'owner' AND a.disabled_at IS NULL \
                     ORDER BY a.created_at ASC, a.agent_id ASC LIMIT 1",
                    (),
                )
                .await
                .map_err(|e| contract_to_rpc(&NexusError::Store(e.to_string()).to_contract_error()))?;
            let Some(row) = rows
                .next()
                .await
                .map_err(|e| contract_to_rpc(&NexusError::Store(e.to_string()).to_contract_error()))?
            else {
                return Err(contract_to_rpc(
                    &NexusError::NotFound("owner identity not found".into())
                        .to_contract_error(),
                ));
            };
            let owner_id: String = row
                .get(0)
                .map_err(|e| contract_to_rpc(&NexusError::Store(e.to_string()).to_contract_error()))?;
            let owner_name: Option<String> = row
                .get(1)
                .map_err(|e| contract_to_rpc(&NexusError::Store(e.to_string()).to_contract_error()))?;
            let meta_json: Option<String> = row
                .get(2)
                .map_err(|e| contract_to_rpc(&NexusError::Store(e.to_string()).to_contract_error()))?;
            let revision: i64 = row
                .get(3)
                .map_err(|e| contract_to_rpc(&NexusError::Store(e.to_string()).to_contract_error()))?;
            let email: Option<String> = row
                .get(4)
                .map_err(|e| contract_to_rpc(&NexusError::Store(e.to_string()).to_contract_error()))?;
            let share_flag: Option<i64> = row
                .get(5)
                .map_err(|e| contract_to_rpc(&NexusError::Store(e.to_string()).to_contract_error()))?;
            let updated_at_ms: Option<i64> = row
                .get(6)
                .map_err(|e| contract_to_rpc(&NexusError::Store(e.to_string()).to_contract_error()))?;
            let meta_val: Value = match meta_json.as_deref() {
                None => json!({}),
                Some(raw) if raw.trim().is_empty() => json!({}),
                Some(raw) => serde_json::from_str(raw).map_err(|err| {
                    contract_to_rpc(
                        &NexusError::Invalid(format!("malformed owner metadata_json: {err}"))
                            .to_contract_error(),
                    )
                })?,
            };
            if !meta_val.is_object() {
                return Err(contract_to_rpc(
                    &NexusError::Invalid(
                        "malformed owner metadata_json: expected JSON object".into(),
                    )
                    .to_contract_error(),
                ));
            }
            Ok(json!({
                "ownerId": owner_id,
                "name": owner_name,
                "displayName": meta_val.get("displayName").cloned().unwrap_or(Value::Null),
                "avatar": meta_val.get(nexus_store::repos::metadata::AGENT_AVATAR_METADATA_KEY).cloned().unwrap_or(Value::Null),
                "email": email,
                "shareEmailWithPeers": share_flag.is_some_and(|v| v != 0),
                "revision": revision,
                "updatedAtMs": updated_at_ms,
            }))
        }
        "owner.profile.sharedEmail" => {
            let c = require(caller)?;
            let is_gateway_service_caller =
                c.session.0 == crate::daemon::daemon_ipc::GATEWAY_SERVICE_SESSION_ID
                    && c.access.as_deref() == Some("gateway");
            if !is_gateway_service_caller
                && !state
                    .identity_admin
                    .caller_is_local_operator(c)
                    .await
                    .map_err(|e| contract_to_rpc(&e))?
            {
                return Err(contract_to_rpc(
                    &NexusError::Forbidden(
                        "shared owner email is restricted to the gateway service or local operator"
                            .into(),
                    )
                    .to_contract_error(),
                ));
            }
            let shared_email = read_shared_owner_email(&state.store)
                .await
                .map_err(|e| contract_to_rpc(&e.to_contract_error()))?;
            Ok(json!({ "ownerEmail": shared_email }))
        }
        "owner.profile.update" => {
            let c = require(caller)?;
            if !state
                .identity_admin
                .caller_is_local_operator(c)
                .await
                .map_err(|e| contract_to_rpc(&e))?
            {
                return Err(contract_to_rpc(
                    &NexusError::Forbidden("owner profile is operator-only".into())
                        .to_contract_error(),
                ));
            }
            let req: OwnerProfileUpdateParams = parse(p)?;
            apply_owner_profile_update(
                &state.store,
                req,
                subscription_now(),
                crate::local_operator::write_display_name,
            )
            .await
            .map_err(|e| contract_to_rpc(&e.to_contract_error()))
        }
        "members" => {
            let c = require(caller)?;
            let r: MemberListRequest = parse(p)?;
            let out = state
                .identity
                .members(c, r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }
        // Self-service rename: the caller (an agent, via its MCP/CLI) changes its own name.
        "rename" => {
            let c = require(caller)?;
            let r: nexus_contracts::RenameRequest = parse(p)?;
            let out = state
                .identity
                .rename(c, r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "status" => {
            let c = require(caller)?;
            let r: StatusRequest = parse(p)?;
            let state_change = r.state;
            let out = state
                .identity
                .status(c, r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            // Bridge a pause/resume into the realtime wake state (spec §2.4): the persisted `paused`
            // flag alone does not hold the bus's in-memory wake decision.
            if let Some(s) = state_change {
                let paused = matches!(s, nexus_contracts::StatusState::Paused);
                state.apply_pause_state_locked(&c.session, paused).await;
            }
            Ok(serde_json::to_value(out).unwrap())
        }
        "daemon.memory" => {
            let c = require_admin(caller)?;
            let is_human = state
                .identity_admin
                .caller_is_human_admin(c)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            if !is_human {
                return Err(RpcError {
                    code: nexus_contracts::codes::FORBIDDEN,
                    message: "daemon.memory requires a human operator".into(),
                    data: None,
                });
            }
            let report = crate::daemon::memory::collect_daemon_memory_report(state).await;
            Ok(serde_json::to_value(report).unwrap())
        }
        "heartbeat" => {
            let c = require(caller)?;
            let out = state
                .identity
                .heartbeat(c)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "identity.attach" => {
            let c = require(caller)?;
            let r: AttachLifecycleRequest = parse(p)?;
            state
                .record_attach_lifecycle(c, &r.session_id)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(json!({ "sessionId": r.session_id.0 }))
        }

        // ---- Freeform entity metadata (authenticated; agent `role` is operator-only and
        // `nexusAclAudit` is daemon-owned, both enforced in set_entity_metadata) ----
        "metadata.get" => {
            let c = require(caller)?;
            let r: MetadataGetRequest = parse(p)?;
            let out = state.get_entity_metadata(c, r).await?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "metadata.set" => {
            let c = require(caller)?;
            let r: MetadataSetRequest = parse(p)?;
            let is_thread_meta = r.entity == nexus_contracts::MetadataEntityKind::Thread;
            let meta_target = r.id.clone();
            let meta_id_kind = r.id_kind.clone();
            let out = state.set_entity_metadata(c, r).await?;
            if is_thread_meta {
                let selector = match meta_id_kind.as_deref() {
                    Some("id") => nexus_store::repos::metadata::ThreadSelector::Id(&meta_target),
                    Some("name") => nexus_store::repos::metadata::ThreadSelector::Name(&meta_target),
                    _ => nexus_store::repos::metadata::ThreadSelector::IdOrName(&meta_target),
                };
                let resolved_tid = Metadata::new(&state.store)
                    .resolve_thread_selector(selector)
                    .await
                    .ok()
                    .flatten();
                Box::pin(
                    super::messaging_views::publish_thread_lifecycle_event_with_id(
                        state,
                        "metadata_updated",
                        &meta_target,
                        resolved_tid,
                        None,
                        None,
                    ),
                )
                .await;
            }
            Ok(serde_json::to_value(out).unwrap())
        }
        "hook.metadata.merge" => {
            let _caller = require_admin(caller)?;
            let r: MessageMetadataMergeRequest = parse(p)?;
            let metadata = Metadata::new(&state.store)
                .merge_message_hook_metadata(
                    &r.message_id.0,
                    &r.invocation_id,
                    &serde_json::Value::Object(r.metadata),
                )
                .await
                .map_err(|e| contract_to_rpc(&e.to_contract_error()))?;
            Ok(json!({
                "messageId": r.message_id,
                "invocationId": r.invocation_id,
                "metadata": metadata,
            }))
        }

        // ---- Durable agent identity/runtime lifecycle ----
        "agent.create" => {
            let c = require(caller)?;
            let r: AgentCreateRequest = parse(p)?;
            let out = state
                .create_agent_identity(c, r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "agent.list" => {
            let c = require(caller)?;
            let r: AgentListRequest = parse(p)?;
            let out = state
                .list_agent_identities(c, r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "agents.roster" => {
            let c = require(caller)?;
            super::session_views::handle_agents_roster(state, c, p.as_ref()).await
        }
        "session.history" => {
            let c = require(caller)?;
            super::session_views::handle_session_history(state, c, p.as_ref()).await
        }
        "session.history.block" => {
            let c = require(caller)?;
            super::session_views::handle_session_history_block(state, c, p.as_ref()).await
        }
        "agent.show" => {
            let c = require(caller)?;
            let r: AgentShowRequest = parse(p)?;
            let out = state
                .show_agent_identity(c, r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "agent.grantAccess" => {
            let c = require(caller)?;
            let r: AgentAccessGrantRequest = parse(p)?;
            let out = state
                .grant_agent_access(c, r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "agent.revokeAccess" => {
            let c = require(caller)?;
            let r: AgentAccessRevokeRequest = parse(p)?;
            let out = state
                .revoke_agent_access(c, r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "agent.transferOwner" => {
            let c = require(caller)?;
            let r: AgentOwnerTransferRequest = parse(p)?;
            let out = state
                .transfer_agent_owner(c, r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "agent.credential.create" => {
            let c = require(caller)?;
            let r: AgentCredentialCreateRequest = parse(p)?;
            let out = state
                .create_agent_credential(c, r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "agent.credential.revoke" => {
            let c = require(caller)?;
            let r: AgentCredentialRevokeRequest = parse(p)?;
            let out = state
                .revoke_agent_credential(c, r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "agent.child_streams" => {
            let c = require(caller)?;
            let r: nexus_contracts::ChildStreamsRequest = parse(p)?;
            let out = state
                .child_streams(c, r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "agent.acp.state" => {
            let c = require(caller)?;
            let r: super::services::acp_session::StateRequest = parse(p)?;
            state
                .acp_session_state(c, r)
                .await
                .map_err(|e| contract_to_rpc(&e))
        }
        "agent.acp.call" => {
            let c = require(caller)?;
            let r: super::services::acp_session::CallRequest = parse(p)?;
            state.acp_session_call(c, r).await
        }
        "agent.runtime.list" => {
            let c = require(caller)?;
            let r: AgentRuntimeListRequest = parse(p)?;
            let out = state
                .list_agent_runtimes(c, r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "agent.doctor" => {
            let c = require(caller)?;
            let r: super::app::agents_doctor::AgentsDoctorRequest = match p {
                Some(v) if !v.is_null() => serde_json::from_value(v.clone())
                    .map_err(|e| invalid_params(format!("invalid agent.doctor params: {e}")))?,
                _ => Default::default(),
            };
            if c.tier != Tier::Admin {
                let self_target = r
                    .name
                    .as_deref()
                    .map(str::trim)
                    .is_some_and(|target| !target.is_empty() && target == c.name);
                if !self_target {
                    return Err(RpcError {
                        code: nexus_contracts::codes::FORBIDDEN,
                        message: "agent.doctor requires admin authority for other agents".into(),
                        data: None,
                    });
                }
            }
            let mut out = state
                .agents_doctor(r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            if c.tier != Tier::Admin {
                let caller_aid = c.agent_id.as_ref().map(|a| a.0.as_str());
                let caller_sid = c.session.0.as_str();
                out.agents.retain(|entry| {
                    caller_aid.is_some_and(|aid| !aid.is_empty() && entry.agent_id == aid)
                        || entry.session_id == caller_sid
                });
                out.total_agents = out.agents.len();
                out.unhealthy_agents = out.agents.iter().filter(|a| !a.healthy).count();
                out.healthy = out.unhealthy_agents == 0;
            }
            Ok(serde_json::to_value(out).unwrap())
        }
        "harness.availability" => {
            let _c = require_admin(caller)?;
            let out = state
                .harness_availability()
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "harness.models" => {
            let _c = require_admin(caller)?;
            let r: super::app::harness_models::HarnessModelsRequest = match p {
                Some(v) if !v.is_null() => serde_json::from_value(v.clone())
                    .map_err(|e| invalid_params(format!("invalid harness.models params: {e}")))?,
                _ => {
                    return Err(invalid_params(
                        "invalid harness.models params: kind is required",
                    ))
                }
            };
            let out = state
                .harness_models(r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "session.idle_status" => {
            let _c = require(caller)?;
            let r: super::authoritative_idle::SessionIdleStatusRequest = match p {
                Some(v) if !v.is_null() => serde_json::from_value(v.clone()).map_err(|e| {
                    invalid_params(format!("invalid session.idle_status params: {e}"))
                })?,
                _ => Default::default(),
            };
            let out = state
                .session_idle_status(r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "session.idle.subscribe" => {
            let _c = require(caller)?;
            let r: super::authoritative_idle::SessionIdleSubscribeRequest = match p {
                Some(v) if !v.is_null() => serde_json::from_value(v.clone()).map_err(|e| {
                    invalid_params(format!("invalid session.idle.subscribe params: {e}"))
                })?,
                _ => Default::default(),
            };
            if r.session_id.as_deref().map(str::trim).filter(|s| !s.is_empty()).is_none()
                && r.name.as_deref().map(str::trim).filter(|s| !s.is_empty()).is_none()
            {
                return Err(invalid_params(
                    "session.idle.subscribe requires sessionId or name",
                ));
            }
            let status = state
                .session_idle_status(
                    super::authoritative_idle::SessionIdleStatusRequest {
                        session_id: r.session_id.clone(),
                        name: r.name.clone(),
                        settle_ms: r.settle_ms,
                    },
                )
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            state
                .idle_tracker
                .subscribe_session(&status.session_id, r.settle_ms);
            state.ensure_idle_watcher_started();
            Ok(json!({
                "subscribed": true,
                "sessionId": status.session_id,
                "event": super::authoritative_idle::SESSION_IDLE_CHANGED_EVENT,
                "topic": super::authoritative_idle::SESSION_IDLE_BUS_TOPIC,
                "settleMs": r.settle_ms,
                "status": status,
            }))
        }

        // ---- Bus / realtime ----
        method if method.starts_with("bus.") => {
            let c = require(caller)?;
            Box::pin(super::consumer_bus::route(
                state,
                c,
                &method[4..],
                p.clone().unwrap_or_else(|| json!({})),
                provenance.kind,
            ))
            .await
        }
        "jobs.list" => {
            let c = require(caller)?;
            crate::daemon::jobs::rpc_jobs_list(state, c)
                .await
                .map_err(map_job_rpc_error)
        }
        "jobs.get" => {
            let c = require(caller)?;
            let params = p.clone().unwrap_or(Value::Null);
            crate::daemon::jobs::rpc_jobs_get(state, c, &params)
                .await
                .map_err(map_job_rpc_error)
        }
        "jobs.create" => {
            let c = require(caller)?;
            let params = p.clone().unwrap_or(Value::Null);
            crate::daemon::jobs::rpc_jobs_create(state, c, &params)
                .await
                .map_err(map_job_rpc_error)
        }
        "jobs.update" => {
            let c = require(caller)?;
            let params = p.clone().unwrap_or(Value::Null);
            crate::daemon::jobs::rpc_jobs_update(state, c, &params)
                .await
                .map_err(map_job_rpc_error)
        }
        "jobs.pause" => {
            let c = require(caller)?;
            let params = p.clone().unwrap_or(Value::Null);
            crate::daemon::jobs::rpc_jobs_set_enabled(state, c, &params, false)
                .await
                .map_err(map_job_rpc_error)
        }
        "jobs.resume" => {
            let c = require(caller)?;
            let params = p.clone().unwrap_or(Value::Null);
            crate::daemon::jobs::rpc_jobs_set_enabled(state, c, &params, true)
                .await
                .map_err(map_job_rpc_error)
        }
        "jobs.delete" => {
            let c = require(caller)?;
            let params = p.clone().unwrap_or(Value::Null);
            crate::daemon::jobs::rpc_jobs_delete(state, c, &params)
                .await
                .map_err(map_job_rpc_error)
        }
        "jobs.runNow" => {
            let c = require(caller)?;
            let params = p.clone().unwrap_or(Value::Null);
            Box::pin(crate::daemon::jobs::rpc_jobs_run_now(state, c, &params))
                .await
                .map_err(map_job_rpc_error)
        }
        "jobs.runs" => {
            let c = require(caller)?;
            let params = p.clone().unwrap_or(Value::Null);
            crate::daemon::jobs::rpc_jobs_runs(state, c, &params)
                .await
                .map_err(map_job_rpc_error)
        }
        "jobs.for_agent" => {
            let c = require(caller)?;
            let params = p.clone().unwrap_or(Value::Null);
            crate::daemon::jobs_brief::rpc_jobs_for_agent(state, c, &params)
                .await
                .map_err(map_job_rpc_error)
        }
        "jobs.set_muted" => {
            let c = require(caller)?;
            let params = p.clone().unwrap_or(Value::Null);
            crate::daemon::jobs_brief::rpc_jobs_set_muted(state, c, &params)
                .await
                .map_err(map_job_rpc_error)
        }
        "jobs.recent_messages" => {
            let c = require(caller)?;
            let params = p.clone().unwrap_or(Value::Null);
            crate::daemon::jobs_brief::rpc_jobs_recent_messages(state, c, &params)
                .await
                .map_err(map_job_rpc_error)
        }
        "send" => {
            let c = require(caller)?;
            Box::pin(route_send_request(state, c, p, provenance)).await
        }
        // NATIVE context compaction — same resolve+revive spine as `prompt`, but the
        // transport runs the REAL operation (structured app-server RPC `thread/compact/start`;
        // headed PTY types `/compact`). Transports without a compact verb error loudly instead of
        // injecting literal text the model would just read as chat.
        "compact" => {
            let action_id = resolved_action_id(explicit_action_id);
            let c = require(caller)?;
            if let Some(params) = p {
                nexus_contracts::prompt::validate_expected_session(params)
                    .map_err(|error| contract_to_rpc(&error))?;
            }
            let r: nexus_contracts::CompactRequest = parse(p)?;
            let session = resolve_session_dispatch_target(
                state,
                c,
                r.agent_id.as_ref(),
                &r.name,
                r.expected_session_id.as_ref(),
                None,
            )
            .await?;
            hold_compact_until_foreground_turn_ends(state, &session).map_err(|error| {
                let outcome = action_outcome_for_error(
                    action_id.clone(),
                    NonMessageActionCode::Compact,
                    None,
                    Some(session.clone()),
                    &error,
                );
                rpc_error_with_action_outcome(error, outcome)
            })?;
            state
                .agent
                .compact_with_instructions(&session, r.instructions.as_deref())
                .await
                .map_err(|e| {
                    let rpc = contract_to_rpc(&e);
                    let outcome = action_outcome_for_error(
                        action_id.clone(),
                        NonMessageActionCode::Compact,
                        None,
                        Some(session.clone()),
                        &rpc,
                    );
                    rpc_error_with_action_outcome(rpc, outcome)
                })?;
            let outcome = ActionOutcome::done(action_id, NonMessageActionCode::Compact)
                .with_session(session.clone());
            Ok(attach_action_outcome(
                serde_json::to_value(nexus_contracts::CompactResponse {
                    started: true,
                    session_id: Some(session),
                })
                .unwrap(),
                outcome,
            ))
        }
        "model" => {
            let action_id = resolved_action_id(explicit_action_id);
            let c = require(caller)?;
            if let Some(params) = p {
                nexus_contracts::prompt::validate_expected_session(params)
                    .map_err(|error| contract_to_rpc(&error))?;
            }
            let r: ModelActionRequest = parse(p)?;
            let model_id = r.model_id.trim();
            if model_id.is_empty() {
                let error = invalid_params("modelId is required");
                let outcome = action_outcome_for_error(
                    action_id,
                    NonMessageActionCode::Model,
                    None,
                    None,
                    &error,
                );
                return Err(rpc_error_with_action_outcome(error, outcome));
            }
            let session = resolve_session_dispatch_target(
                state,
                c,
                r.agent_id.as_ref(),
                &r.name,
                r.expected_session_id.as_ref(),
                None,
            )
            .await?;
            let row = prompt_target_row_by_session(state, &session).await?;
            if !has_headed_model_switch(&row) {
                let outcome = ActionOutcome::not_possible(
                    action_id,
                    NonMessageActionCode::Model,
                    "This session transport does not support switching models in place.",
                )
                .with_session(session);
                return Ok(attach_action_outcome(json!({ "ok": false }), outcome));
            }
            let agent_id = match row.agent_id {
                Some(id) => id,
                None => {
                    let error = invalid_params("model switch requires an agentId");
                    let outcome = action_outcome_for_error(
                        action_id,
                        NonMessageActionCode::Model,
                        None,
                        Some(session),
                        &error,
                    );
                    return Err(rpc_error_with_action_outcome(error, outcome));
                }
            };
            let result = state
                .acp_session_call(
                    c,
                    super::services::acp_session::CallRequest {
                        agent_id,
                        expected_session_id: session.0.clone(),
                        method: nexus_contracts::headed_models::QUEUE_MODEL_SWITCH.to_owned(),
                        params: json!({
                            "sessionId": session.0,
                            "modelId": model_id,
                            "actionId": action_id,
                        }),
                    },
                )
                .await
                .map_err(|error| {
                    let outcome = action_outcome_for_error(
                        action_id.clone(),
                        NonMessageActionCode::Model,
                        None,
                        Some(session.clone()),
                        &error,
                    );
                    rpc_error_with_action_outcome(error, outcome)
                })?;
            let outcome = ActionOutcome::done(action_id, NonMessageActionCode::Model)
                .with_session(session);
            Ok(attach_action_outcome(result, outcome))
        }
        "clear" => {
            let action_id = resolved_action_id(explicit_action_id);
            let c = require(caller)?;
            if let Some(params) = p {
                nexus_contracts::prompt::validate_expected_session(params)
                    .map_err(|error| contract_to_rpc(&error))?;
            }
            let r: ClearActionRequest = parse(p)?;
            let session = resolve_session_dispatch_target(
                state,
                c,
                r.agent_id.as_ref(),
                &r.name,
                r.expected_session_id.as_ref(),
                None,
            )
            .await?;
            let row = prompt_target_row_by_session(state, &session).await?;
            match prompt_slash_action(&row, "/clear") {
                Ok(Some(PromptSlashAction::PromptVerbatim)) => {
                    state
                        .agent
                        .prompt(&session, "/clear".to_string())
                        .await
                        .map_err(|error| {
                            let rpc = contract_to_rpc(&error);
                            let outcome = action_outcome_for_error(
                                action_id.clone(),
                                NonMessageActionCode::Clear,
                                None,
                                Some(session.clone()),
                                &rpc,
                            );
                            rpc_error_with_action_outcome(rpc, outcome)
                        })?;
                    let outcome = ActionOutcome::done(action_id, NonMessageActionCode::Clear)
                        .with_session(session.clone());
                    Ok(attach_action_outcome(
                        json!({ "cleared": true, "sessionId": session.0 }),
                        outcome,
                    ))
                }
                Ok(_) => {
                    let outcome = ActionOutcome::not_possible(
                        action_id,
                        NonMessageActionCode::Clear,
                        "This session transport cannot clear conversation context.",
                    )
                    .with_session(session.clone());
                    Ok(attach_action_outcome(
                        json!({ "cleared": false, "sessionId": session.0 }),
                        outcome,
                    ))
                }
                Err(error) => {
                    let outcome = ActionOutcome::not_possible(
                        action_id,
                        NonMessageActionCode::Clear,
                        error.message,
                    )
                    .with_session(session.clone());
                    Ok(attach_action_outcome(
                        json!({ "cleared": false, "sessionId": session.0 }),
                        outcome,
                    ))
                }
            }
        }
        "slash_command" => {
            let action_id = resolved_action_id(explicit_action_id);
            let c = require(caller)?;
            if let Some(params) = p {
                nexus_contracts::prompt::validate_expected_session(params)
                    .map_err(|error| contract_to_rpc(&error))?;
            }
            let r: SlashCommandActionRequest = parse(p)?;
            let Some(command_name) = normalize_slash_command_name(&r.command_name) else {
                let error = invalid_params("commandName must be a valid slash command name");
                let outcome = action_outcome_for_error(
                    action_id,
                    NonMessageActionCode::SlashCommand,
                    None,
                    None,
                    &error,
                );
                return Err(rpc_error_with_action_outcome(error, outcome));
            };
            let session = resolve_session_dispatch_target(
                state,
                c,
                r.agent_id.as_ref(),
                &r.name,
                r.expected_session_id.as_ref(),
                None,
            )
            .await?;
            let row = prompt_target_row_by_session(state, &session).await?;
            let rendered = match r.args.as_deref().map(str::trim).filter(|a| !a.is_empty()) {
                Some(args) => format!("/{command_name} {args}"),
                None => format!("/{command_name}"),
            };
            match prompt_slash_action(&row, &rendered) {
                Ok(Some(PromptSlashAction::NativeCompact(instructions))) => {
                    hold_compact_until_foreground_turn_ends(state, &session).map_err(|error| {
                        let outcome = action_outcome_for_error(
                            action_id.clone(),
                            NonMessageActionCode::SlashCommand,
                            Some(&command_name),
                            Some(session.clone()),
                            &error,
                        );
                        rpc_error_with_action_outcome(error, outcome)
                    })?;
                    state
                        .agent
                        .compact_with_instructions(&session, instructions.as_deref())
                        .await
                        .map_err(|e| {
                            let rpc = contract_to_rpc(&e);
                            let outcome = action_outcome_for_error(
                                action_id.clone(),
                                NonMessageActionCode::SlashCommand,
                                Some(&command_name),
                                Some(session.clone()),
                                &rpc,
                            );
                            rpc_error_with_action_outcome(rpc, outcome)
                        })?;
                    let outcome = ActionOutcome::done(action_id, NonMessageActionCode::SlashCommand)
                        .with_command_name(command_name)
                        .with_session(session.clone());
                    Ok(attach_action_outcome(
                        json!({ "executed": true, "sessionId": session.0 }),
                        outcome,
                    ))
                }
                Ok(Some(PromptSlashAction::QueueModelSwitch(model))) => {
                    let agent_id = match row.agent_id {
                        Some(id) => id,
                        None => {
                            let error = invalid_params("/model requires agentId");
                            let outcome = action_outcome_for_error(
                                action_id,
                                NonMessageActionCode::SlashCommand,
                                Some(&command_name),
                                Some(session),
                                &error,
                            );
                            return Err(rpc_error_with_action_outcome(error, outcome));
                        }
                    };
                    let result = state
                        .acp_session_call(
                            c,
                            super::services::acp_session::CallRequest {
                                agent_id,
                                expected_session_id: session.0.clone(),
                                method: nexus_contracts::headed_models::QUEUE_MODEL_SWITCH
                                    .to_owned(),
                                params: json!({
                                    "sessionId": session.0,
                                    "modelId": model,
                                    "actionId": action_id,
                                }),
                            },
                        )
                        .await
                        .map_err(|error| {
                            let outcome = action_outcome_for_error(
                                action_id.clone(),
                                NonMessageActionCode::SlashCommand,
                                Some(&command_name),
                                Some(session.clone()),
                                &error,
                            );
                            rpc_error_with_action_outcome(error, outcome)
                        })?;
                    let outcome = ActionOutcome::done(action_id, NonMessageActionCode::SlashCommand)
                        .with_command_name(command_name)
                        .with_session(session);
                    Ok(attach_action_outcome(result, outcome))
                }
                Ok(Some(PromptSlashAction::PromptVerbatim)) => {
                    state.agent.prompt(&session, rendered).await.map_err(|error| {
                        let rpc = contract_to_rpc(&error);
                        let outcome = action_outcome_for_error(
                            action_id.clone(),
                            NonMessageActionCode::SlashCommand,
                            Some(&command_name),
                            Some(session.clone()),
                            &rpc,
                        );
                        rpc_error_with_action_outcome(rpc, outcome)
                    })?;
                    let outcome = ActionOutcome::done(action_id, NonMessageActionCode::SlashCommand)
                        .with_command_name(command_name)
                        .with_session(session.clone());
                    Ok(attach_action_outcome(
                        json!({ "executed": true, "sessionId": session.0 }),
                        outcome,
                    ))
                }
                Ok(None) => {
                    let outcome = ActionOutcome::not_possible(
                        action_id,
                        NonMessageActionCode::SlashCommand,
                        format!("Command /{command_name} is not supported on this session."),
                    )
                    .with_command_name(command_name)
                    .with_session(session.clone());
                    Ok(attach_action_outcome(
                        json!({ "executed": false, "sessionId": session.0 }),
                        outcome,
                    ))
                }
                Err(error) => {
                    let outcome = ActionOutcome::not_possible(
                        action_id,
                        NonMessageActionCode::SlashCommand,
                        error.message,
                    )
                    .with_command_name(command_name)
                    .with_session(session.clone());
                    Ok(attach_action_outcome(
                        json!({ "executed": false, "sessionId": session.0 }),
                        outcome,
                    ))
                }
            }
        }
        // Send a natively queued input now (a headed harness's Ctrl+Enter "send now" control).
        // Writes only while a native queue entry is visible; `sent: false` means nothing was queued.
        "send_now" => {
            let c = require(caller)?;
            // Target write authorization (narrow, documented policy): send_now presses a harness
            // key in an agent's terminal, an operator control like Stop. Only the verified local
            // operator may use it, or (T-1296) a privileged agent; other agents and principals are
            // refused before anything resolves.
            if !is_local_operator_caller(c) && !is_privileged_agent(state, c).await? {
                return Err(unauthorized(
                    "send_now is an operator control: only the local operator may press a harness send-now key",
                ));
            }
            if let Some(params) = p {
                nexus_contracts::prompt::validate_expected_session(params)
                    .map_err(|error| contract_to_rpc(&error))?;
            }
            // Same session selectors as `compact`.
            let r: nexus_contracts::CompactRequest = parse(p)?;
            let session = resolve_session_dispatch_target(
                state,
                c,
                r.agent_id.as_ref(),
                &r.name,
                r.expected_session_id.as_ref(),
                None,
            )
            .await?;
            let sent = state
                .agent
                .send_queued_now(&session)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(json!({ "sent": sent, "sessionId": session.0 }))
        }
        // Pre-warm an agent's ACP session WITHOUT injecting — the AionUi "spawn at
        // conversation-open" move. The web console calls this when a DM pane opens (the `observe`
        // subscribe), so the harness is spawned + the session opened/resumed BEFORE the first
        // send. Without it, message #1 pays the full cold-start (`npx` + ACP initialize +
        // `session/new`) synchronously — the latency the operator notices vs AionUi.
        "warm" => {
            let c = require(caller)?;
            let r: nexus_contracts::WarmRequest = parse(p)?;
            match r.agent_id.as_ref() {
                Some(agent_id) => ensure_alive_agent_by_id(state, agent_id).await,
                None => state
                    .ensure_alive(&r.name, &c.project)
                    .await
                    .map_err(|e| contract_to_rpc(&e)),
            }?;
            Ok(serde_json::to_value(nexus_contracts::WarmResponse { warm: true }).unwrap())
        }

        "consume" => {
            let c = require(caller)?;
            let r: ConsumeRequest = parse(p)?;
            let out = state
                .realtime
                .consume(c, r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "inbox.subscribe" => {
            let c = require(caller)?;
            let r: InboxSubscribeRequest = parse(p)?;
            let out = inbox_subscribe(state, c, r).await?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "inbox.next" => {
            let c = require(caller)?;
            let r: InboxSubscriptionNextRequest = parse(p)?;
            let out = inbox_subscription_next(state, c, r).await?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "inbox.subscriptionAck" => {
            let c = require(caller)?;
            let r: InboxSubscriptionAckRequest = parse(p)?;
            let out = inbox_subscription_ack(state, c, r).await?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "inbox.unsubscribe" => {
            let c = require(caller)?;
            let r: InboxUnsubscribeRequest = parse(p)?;
            let out = inbox_unsubscribe(state, c, r).await?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "ack" => {
            let c = require(caller)?;
            let r: AckRequest = parse(p)?;
            let out = state
                .realtime
                .ack(c, r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "ackThreads" => {
            let c = require(caller)?;
            let r: AckThreadsRequest = parse(p)?;
            let out = state
                .realtime
                .ack_threads(c, r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }

        // ---- Threads ----
        "thread.new" => {
            let c = require(caller)?;
            let r: CreateThreadRequest = parse(p)?;
            let thread_name = r.name.clone();
            state
                .bus
                .create_thread(c, r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Box::pin(super::messaging_views::publish_thread_lifecycle_event(
                state,
                "created",
                &thread_name,
                None,
                None,
            ))
            .await;
            Ok(Value::Null)
        }
        "thread.join" => {
            let c = require(caller)?;
            let r: JoinThreadRequest = parse(p)?;
            state
                .bus
                .join_thread(c, r.clone())
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            notify_thread_add(state, c, &c.name, &r.name).await?;
            Box::pin(super::messaging_views::publish_thread_lifecycle_event(
                state,
                "member_added",
                &r.name,
                None,
                Some(&c.name),
            ))
            .await;
            Ok(Value::Null)
        }
        "thread.leave" => {
            let c = require(caller)?;
            let r: LeaveThreadRequest = parse(p)?;
            let thread_name = r.name.clone();
            state
                .bus
                .leave_thread(c, r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Box::pin(super::messaging_views::publish_thread_lifecycle_event(
                state,
                "member_removed",
                &thread_name,
                None,
                Some(&c.name),
            ))
            .await;
            Ok(Value::Null)
        }
        "thread.archive" => {
            let c = require(caller)?;
            let r: ArchiveThreadRequest = parse(p)?;
            let thread_name = r.name.clone();
            state
                .bus
                .archive_thread(c, r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Box::pin(super::messaging_views::publish_thread_lifecycle_event(
                state,
                "archived",
                &thread_name,
                None,
                None,
            ))
            .await;
            Ok(Value::Null)
        }
        "thread.delete" => {
            let c = require(caller)?;
            let r: DeleteThreadRequest = parse(p)?;
            let thread_name = r.name.clone();
            let deleted_thread_id = nexus_store::repos::RoutingThreads::new(&state.store)
                .find_by_name_or_id(&thread_name)
                .await
                .ok()
                .flatten()
                .map(|row| row.thread_id.0);
            state
                .bus
                .delete_thread(c, r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Box::pin(super::messaging_views::publish_thread_lifecycle_event_with_id(
                state,
                "deleted",
                &thread_name,
                deleted_thread_id,
                None,
                None,
            ))
            .await;
            Ok(Value::Null)
        }
        "thread.rename" => {
            let c = require_user_reach(caller)?;
            let r: RenameThreadRequest = parse(p)?;
            let old_name = r.name.clone();
            let new_name = r.new_name.clone();
            state
                .bus
                .rename_thread(c, r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Box::pin(super::messaging_views::publish_thread_lifecycle_event(
                state,
                "renamed",
                &new_name,
                Some(&old_name),
                None,
            ))
            .await;
            Ok(Value::Null)
        }
        "thread.addMember" => {
            let c = require(caller)?;
            let expected_thread_id = extract_expected_thread_id(p.as_ref())?;
            let r: nexus_contracts::ThreadMemberRequest = parse(p)?;
            // Delegated peer callers carry synthetic project `"default"` and MUST NEVER
            // reassign a local agent's workspace via `ensure_in_workspace`.
            let is_delegated_peer = c.locality == nexus_contracts::Locality::Trusted
                && matches!(c.access.as_deref(), Some("peer" | "peer:owner"));
            if !is_delegated_peer {
                // The member must live in the thread's workspace or fan-out can't reach it (spec §12.4).
                state
                    .ensure_in_workspace(&r.member, &c.project)
                    .await
                    .map_err(|e| contract_to_rpc(&e))?;
            }
            state
                .bus
                .add_thread_member_checked(c, r.clone(), expected_thread_id)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            if !is_remote_qualified_name(&r.member) {
                notify_thread_add(state, c, &r.member, &r.name).await?;
            }
            Box::pin(super::messaging_views::publish_thread_lifecycle_event(
                state,
                "member_added",
                &r.name,
                None,
                Some(&r.member),
            ))
            .await;
            Ok(Value::Null)
        }
        "thread.removeMember" => {
            let c = require(caller)?;
            let expected_thread_id = extract_expected_thread_id(p.as_ref())?;
            let r: nexus_contracts::ThreadMemberRequest = parse(p)?;
            let thread_name = r.name.clone();
            let member_name = r.member.clone();
            state
                .bus
                .remove_thread_member_checked(c, r, expected_thread_id)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Box::pin(super::messaging_views::publish_thread_lifecycle_event(
                state,
                "member_removed",
                &thread_name,
                None,
                Some(&member_name),
            ))
            .await;
            Ok(Value::Null)
        }
        "thread.members" => {
            let c = require(caller)?;
            let r: ThreadMembersRequest = parse(p)?;
            let out = state
                .bus
                .thread_members(c, r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "threads" => {
            let c = require(caller)?;
            let out = state
                .bus
                .threads(c)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }

        // ---- Notification sources ----
        // Source pushes arrive after the gateway has verified any remote HMAC and the command
        // worker has resolved the caller.
        "push" => {
            let c = require(caller)?;
            let r: PushRequest = parse(p)?;
            let out = state
                .push_as_source(c, r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }

        // ---- Source lifecycle ----
        "source.register" => {
            let c = require(caller)?;
            let r: SourceRegisterRequest = parse(p)?;
            let out = state
                .register_source(c, r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "source.list" => {
            let _ = require(caller)?;
            let out = state
                .list_sources()
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "source.show" => {
            let _ = require(caller)?;
            let r: SourceRef = parse(p)?;
            let out = state
                .show_source(&r.name)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "source.enable" => {
            let _ = require(caller)?;
            let r: SourceRef = parse(p)?;
            let out = state
                .set_source_enabled(&r.name, true)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "source.disable" => {
            let _ = require(caller)?;
            let r: SourceRef = parse(p)?;
            let out = state
                .set_source_enabled(&r.name, false)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "source.rotate" => {
            let c = require(caller)?;
            let r: SourceRef = parse(p)?;
            let out = state
                .rotate_source(c, &r.name)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "source.remove" => {
            let _ = require(caller)?;
            let r: SourceRef = parse(p)?;
            let out = state
                .delete_source(&r.name)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "source.token" => {
            let c = require(caller)?;
            let r: SourceRef = parse(p)?;
            let out = state
                .source_token(c, &r.name)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }

        // ---- Topics ----
        "subscribe" => {
            let c = require(caller)?;
            let r: SubscribeRequest = parse(p)?;
            let out = state
                .bus
                .subscribe(c, r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "unsubscribe" => {
            let c = require(caller)?;
            let r: UnsubscribeRequest = parse(p)?;
            state
                .bus
                .unsubscribe(c, r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(Value::Null)
        }
        "topics" => {
            let c = require(caller)?;
            let out = state.bus.topics(c).await.map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }

        // ---- Search ----
        "search" => {
            require_gateway_read(state, "search")?;
            let c = require(caller)?;
            let r: SearchRequest = parse(p)?;
            let query_str = r.query.clone();
            let limit = r.limit.unwrap_or(50) as usize;
            let has_thread_filter = r.thread.is_some();
            let with_filter = r.with.clone();
            let mut out = state
                .search
                .search(c, r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            // T-1867: when `identities` is enabled, `nexus msg search` acts as a thin wrapper
            // over the caller's persistent inbox (merging any persisted inbox hits not already in
            // core search results). Zero overhead when `identities` is disabled.
            if !has_thread_filter && state.plugin_runtime.has_identities_inbox() {
                let is_operator =
                    c.tier == nexus_contracts::Tier::Admin && c.agent_id.is_none();
                let caller_aid = c.agent_id.as_ref().map(|a| a.0.as_str());
                if let Ok(Some(rows)) = state
                    .plugin_runtime
                    .dispatch_inbox_search(
                        caller_aid,
                        is_operator,
                        None,
                        &query_str,
                        with_filter.as_deref(),
                        None,
                        limit,
                    )
                    .await
                {
                    let mut seen: std::collections::HashSet<String> = out
                        .hits
                        .iter()
                        .map(|h| h.message_id.0.clone())
                        .collect();
                    for row in rows {
                        let mid = row
                            .get("messageId")
                            .and_then(|v| v.as_str())
                            .unwrap_or("")
                            .to_string();
                        if mid.is_empty() || !seen.insert(mid.clone()) {
                            continue;
                        }
                        let from = row
                            .get("fromName")
                            .and_then(|v| v.as_str())
                            .unwrap_or("unknown")
                            .to_string();
                        if let Some(ref with_name) = with_filter {
                            if !from.eq_ignore_ascii_case(with_name) {
                                continue;
                            }
                        }
                        let when = row
                            .get("createdAtMs")
                            .and_then(|v| v.as_i64())
                            .unwrap_or(0);
                        let body = row
                            .get("body")
                            .and_then(|v| v.as_str())
                            .unwrap_or("")
                            .to_string();
                        out.hits.push(nexus_contracts::SearchHit {
                            message_id: nexus_contracts::MessageId(mid),
                            from,
                            when,
                            snippet: body,
                            score: 1.0,
                        });
                    }
                    if out.hits.len() > limit {
                        out.hits.truncate(limit);
                    }
                }
            }
            Ok(serde_json::to_value(out).unwrap())
        }
        "history" => {
            let c = require(caller)?;
            let r: HistoryRequest = parse(p)?;
            if state.store.has_split_authority() {
                if let Some(ref thread_ref) = r.thread {
                    let row = nexus_store::repos::RoutingThreads::new(&state.store)
                        .find_by_name_or_id(thread_ref)
                        .await
                        .map_err(|e| contract_to_rpc(&e.to_contract_error()))?
                        .ok_or_else(|| {
                            contract_to_rpc(
                                &NexusError::NotFound(thread_ref.clone()).to_contract_error(),
                            )
                        })?;
                    let is_operator =
                        c.tier == nexus_contracts::Tier::Admin && c.agent_id.is_none();
                    let caller_aid = c.agent_id.as_ref().map(|a| a.0.as_str());
                    let msgs = nexus_store::repos::thread_history::read_thread_page(
                        &state.store,
                        &row.thread_id.0,
                        caller_aid,
                        is_operator,
                        r.before.map(|ts| (ts, None)),
                        r.limit.unwrap_or(50),
                    )
                    .await
                    .map_err(|e| contract_to_rpc(&e.to_contract_error()))?;
                    let entries = msgs
                        .into_iter()
                        .map(|m| nexus_contracts::HistoryEntry {
                            from: m
                                .from_name
                                .or(m.from_agent_id)
                                .unwrap_or_else(|| "unknown".to_string()),
                            when: m.created_at,
                            summary: m.summary,
                            body: m.body,
                        })
                        .collect();
                    return Ok(
                        serde_json::to_value(nexus_contracts::HistoryResponse { entries })
                            .unwrap(),
                    );
                }
                require_gateway_read(state, "history")?;
            }
            let limit = r.limit.unwrap_or(50) as usize;
            let has_thread_or_topic = r.thread.is_some() || r.topic.is_some();
            let with_filter = r.with.clone();
            let before_filter = r.before;
            let mut out = state
                .search
                .history(c, r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            // T-1867: when `identities` is enabled, `nexus msg history` acts as a thin wrapper
            // over the caller's persistent inbox (merging persistent inbox messages so history
            // survives daemon restarts even after transport.db is pruned).
            if !has_thread_or_topic && state.plugin_runtime.has_identities_inbox() {
                let is_operator =
                    c.tier == nexus_contracts::Tier::Admin && c.agent_id.is_none();
                let caller_aid = c.agent_id.as_ref().map(|a| a.0.as_str());
                if let Ok(Some(rows)) = state
                    .plugin_runtime
                    .dispatch_inbox_list(
                        caller_aid,
                        is_operator,
                        None,
                        None,
                        with_filter.as_deref(),
                        before_filter,
                        limit,
                    )
                    .await
                {
                    let mut existing: std::collections::HashSet<(String, i64, String)> = out
                        .entries
                        .iter()
                        .map(|e| (e.from.clone(), e.when, e.body.clone()))
                        .collect();
                    for row in rows {
                        let from = row
                            .get("fromName")
                            .and_then(|v| v.as_str())
                            .unwrap_or("unknown")
                            .to_string();
                        if let Some(ref with_name) = with_filter {
                            if !from.eq_ignore_ascii_case(with_name) {
                                continue;
                            }
                        }
                        let when = row
                            .get("createdAtMs")
                            .and_then(|v| v.as_i64())
                            .unwrap_or(0);
                        if let Some(before) = before_filter {
                            if when >= before {
                                continue;
                            }
                        }
                        let body = row
                            .get("body")
                            .and_then(|v| v.as_str())
                            .unwrap_or("")
                            .to_string();
                        let summary = row
                            .get("summary")
                            .and_then(|v| v.as_str())
                            .map(ToString::to_string);
                        if existing.insert((from.clone(), when, body.clone())) {
                            out.entries.push(nexus_contracts::HistoryEntry {
                                from,
                                when,
                                summary,
                                body,
                            });
                        }
                    }
                    out.entries.sort_by_key(|e| e.when);
                    if out.entries.len() > limit {
                        let drop = out.entries.len() - limit;
                        out.entries.drain(0..drop);
                    }
                }
            }
            Ok(serde_json::to_value(out).unwrap())
        }
        "read" => {
            let c = require(caller)?;
            let r: ReadRequest = parse(p)?;
            if state.store.has_split_authority() {
                let is_operator = c.tier == nexus_contracts::Tier::Admin && c.agent_id.is_none();
                let caller_aid = c.agent_id.as_ref().map(|a| a.0.as_str());
                match nexus_store::repos::thread_history::read_thread_message_by_id(
                    &state.store,
                    &r.id.0,
                    caller_aid,
                    is_operator,
                )
                .await
                {
                    Ok(Some(m)) => {
                        let provenance = serde_json::from_str::<nexus_contracts::Provenance>(
                            &m.provenance_json,
                        )
                        .map_err(|_| {
                            contract_to_rpc(
                                &NexusError::Store(
                                    "unrepresentable core thread message provenance".into(),
                                )
                                .to_contract_error(),
                            )
                        })?;
                        if provenance.from.trim().is_empty() {
                            return Err(contract_to_rpc(
                                &NexusError::Store(
                                    "unrepresentable core thread message provenance: empty sender"
                                        .into(),
                                )
                                .to_contract_error(),
                            ));
                        }
                        let project = match m
                            .project
                            .as_deref()
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                        {
                            Some(p) => p.to_string(),
                            None => nexus_store::repos::RoutingThreads::new(&state.store)
                                .find_by_id(&m.thread_id)
                                .await
                                .map_err(|e| contract_to_rpc(&e.to_contract_error()))?
                                .map(|row| row.project)
                                .filter(|p| !p.trim().is_empty())
                                .ok_or_else(|| {
                                    contract_to_rpc(
                                        &NexusError::Store(
                                            "unrepresentable core thread message: missing project"
                                                .into(),
                                        )
                                        .to_contract_error(),
                                    )
                                })?,
                        };
                        let from = m
                            .from_name
                            .as_deref()
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(ToString::to_string)
                            .unwrap_or_else(|| provenance.from.clone());
                        let msg = nexus_contracts::Message {
                            id: nexus_contracts::MessageId(m.message_id),
                            project: nexus_contracts::ProjectId(project),
                            from,
                            scope: nexus_contracts::Scope::Thread,
                            thread: Some(nexus_contracts::ThreadId(m.thread_id)),
                            topic: m.topic.map(nexus_contracts::TopicId),
                            body: m.body,
                            summary: m.summary,
                            provenance,
                            created_at: m.created_at,
                            auto_reply: false,
                            relay: None,
                        };
                        return Ok(serde_json::to_value(msg).unwrap());
                    }
                    Ok(None) => require_gateway_read(state, "read")?,
                    Err(e) => return Err(contract_to_rpc(&e.to_contract_error())),
                }
            }
            let out = state
                .read_message(c, &r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }

        // ---- Admin (tier-gated before target parsing/lookup; AdminPort also guards) ----
        "admin.remove" => {
            let c = require_admin_or_owner_peer(caller)?;
            let r: RemoveRequest = parse(p)?;
            let out = state
                .remove_agent(c, r.agent_id.as_ref(), &r.name, r.kill)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }
        // EVICT — remove the agent from every thread it's in (session + process untouched).
        "admin.evict" => {
            let c = require_admin_or_owner_peer(caller)?;
            let r: RemoveRequest = parse(p)?;
            let name = Box::pin(state.evict_agent(r.agent_id.as_ref(), &r.name, &c.project))
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(RemoveResponse {
                name: Some(name),
                status: "evicted".into(),
            })
            .unwrap())
        }
        // DELETE — purge the agent entirely (kill process + erase all daemon-store rows).
        "admin.delete" => {
            let c = require_admin_or_owner_peer(caller)?;
            let r: RemoveRequest = parse(p)?;
            let out = Box::pin(state.delete_agent(c, r.agent_id.as_ref(), &r.name))
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "admin.rename" => {
            let c = require_admin(caller)?;
            let r: AdminRenameRequest = parse(p)?;
            let out = state
                .identity
                .admin_rename(c, r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "admin.assign" => {
            let c = require_admin(caller)?;
            let r: AdminAssignRequest = parse(p)?;
            let out = state
                .identity
                .admin_assign(c, r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "admin.assignRole" => {
            let c = require_admin(caller)?;
            let r: AssignRoleRequest = parse(p)?;
            let out = state
                .assign_agent_role(c, r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "admin.assignProject" => {
            let c = require_admin(caller)?;
            let r: AssignProjectRequest = parse(p)?;
            let out = state
                .assign_agent_project(c, r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "admin.grantTier" => {
            let c = require_admin(caller)?;
            let r: GrantTierRequest = parse(p)?;
            let out = state
                .grant_agent_tier(c, r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "admin.group.assign" => {
            let c = require_admin(caller)?;
            let r: AdminGroupAssignRequest = parse(p)?;
            let out = state
                .assign_agent_group(c, r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "admin.channel" => {
            let c = require_admin(caller)?;
            let r: ChannelRequest = parse(p)?;
            state
                .admin
                .channel(c, r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(Value::Null)
        }
        "admin.route" => {
            let c = require_admin(caller)?;
            let r: RouteForwardRequest = parse(p)?;
            state
                .admin
                .route(c, r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(Value::Null)
        }
        "admin.monitor" => {
            let c = require_admin(caller)?;
            let r: MonitorRequest = parse(p)?;
            state
                .admin
                .monitor(c, r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(Value::Null)
        }
        "admin.dlq.list" => {
            let _c = require_admin(caller)?;
            let r: DlqListRequest = parse(p)?;
            let out = admin_dlq_list(state, r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "admin.dlq.requeue" => {
            let c = require_admin(caller)?;
            let r: DlqRequeueRequest = parse(p)?;
            let out = admin_dlq_requeue(state, c, r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "admin.dlq.purge" => {
            let c = require_admin(caller)?;
            let r: DlqPurgeRequest = parse(p)?;
            let out = admin_dlq_purge(state, c, r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "admin.catalog.refresh" => {
            let _c = require_admin(caller)?;
            let harness = p
                .as_ref()
                .and_then(|v| v.get("harness"))
                .and_then(Value::as_str)
                .unwrap_or("claude")
                .trim()
                .to_ascii_lowercase();
            if harness != "claude" {
                return Err(contract_to_rpc(&ContractError {
                    code: nexus_contracts::codes::INVALID_PARAMS,
                    message: format!("unsupported catalog refresh harness: {harness}"),
                }));
            }
            let account = p
                .as_ref()
                .and_then(|v| v.get("account"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let target_account = account.unwrap_or(
                nexus_harness_claude::native::catalog_cache::HOST_ACCOUNT_KEY,
            );
            let nexus_home = std::path::Path::new(state.nexus_home());
            let ctx = crate::daemon::account_launch::resolve_claude_catalog_probe_context(
                &state.store,
                nexus_home,
                target_account,
                Some(state.plugin_runtime.as_ref()),
            )
            .await
            .map_err(|err| {
                contract_to_rpc(&ContractError {
                    code: nexus_contracts::codes::INVALID_PARAMS,
                    message: err.to_string(),
                })
            })?;
            if let Some(pty) = &state.pty {
                pty.clear_claude_session_catalog_caches();
            }
            let (version, catalog) = state
                .claude_catalog_cache
                .refresh(&ctx, target_account)
                .await
                .map_err(|err| {
                    contract_to_rpc(&ContractError {
                        code: nexus_contracts::codes::INTERNAL_ERROR,
                        message: err,
                    })
                })?;
            Ok(serde_json::json!({
                "refreshed": true,
                "harness": "claude",
                "accountKey": target_account,
                "claudeVersion": version,
                "optionCount": catalog.options.len(),
            }))
        }
        "plugin.register" => {
            let caller = require(caller)?;
            let request: nexus_contracts::RegisterPlugin = parse(p)?;
            let result = super::proxy_control::registration::register(state, caller, request)
                .await
                .map_err(|error| contract_to_rpc(&error))?;
            Ok(serde_json::to_value(result).unwrap())
        }
        "proxy.event" => {
            let caller = require(caller)?;
            let event: super::proxy_control::events::ProxyDeliveryEvent = parse(p)?;
            let ack = super::proxy_control::events::ingest_proxy_event(state, caller, event)
                .await
                .map_err(|error| contract_to_rpc(&error))?;
            Ok(serde_json::to_value(ack).unwrap())
        }
        "proxy.raw_stream.ingest" => {
            let caller = require(caller)?;
            let record: super::proxy_control::raw_stream::RawStreamRecord = parse(p)?;
            let published = super::proxy_control::raw_stream::handle_ingest_rpc(state, caller, record)
                .await
                .map_err(|error| contract_to_rpc(&error))?;
            Ok(serde_json::to_value(published).unwrap())
        }
        "proxy.raw_stream.read" => {
            let caller = require(caller)?;
            let req: super::proxy_control::raw_stream::RawStreamReadRequest = parse(p)?;
            let resp = super::proxy_control::raw_stream::handle_read_rpc(state, caller, req)
                .await
                .map_err(|error| contract_to_rpc(&error))?;
            Ok(serde_json::to_value(resp).unwrap())
        }
        "conversation.steps.list" => {
            let caller = require(caller)?;
            #[derive(serde::Deserialize)]
            #[serde(rename_all = "camelCase")]
            struct ListStepsReq {
                session_id: String,
                #[serde(default)]
                helper_id: Option<String>,
                #[serde(default)]
                after_number: u64,
                #[serde(default)]
                limit: Option<usize>,
            }
            let req: ListStepsReq = parse(p)?;
            authorize_conversation_steps_read(state, caller, &req.session_id).await?;
            let steps = nexus_store::repos::ConversationSteps::new(&state.store)
                .list_steps(
                    &req.session_id,
                    req.helper_id.as_deref(),
                    req.after_number,
                    req.limit.unwrap_or(500),
                )
                .await
                .map_err(|error| contract_to_rpc(&error.to_contract_error()))?;
            Ok(serde_json::json!({ "steps": steps }))
        }
        "conversation.steps.helpers" => {
            let caller = require(caller)?;
            #[derive(serde::Deserialize)]
            #[serde(rename_all = "camelCase")]
            struct ListHelpersReq {
                session_id: String,
            }
            let req: ListHelpersReq = parse(p)?;
            authorize_conversation_steps_read(state, caller, &req.session_id).await?;
            let helpers = nexus_store::repos::ConversationSteps::new(&state.store)
                .list_helper_streams(&req.session_id)
                .await
                .map_err(|error| contract_to_rpc(&error.to_contract_error()))?;
            Ok(serde_json::json!({ "helpers": helpers }))
        }
        "proxy.mode.get" => {
            let caller = require(caller)?;
            let req: super::proxy_control::lifecycle::ProxyModeGetRequest = parse(p)?;
            let resp = super::proxy_control::lifecycle::handle_mode_get_rpc(state, caller, req)
                .await
                .map_err(|error| contract_to_rpc(&error))?;
            Ok(serde_json::to_value(resp).unwrap())
        }
        "proxy.mode.set" => {
            let caller = require(caller)?;
            let req: super::proxy_control::lifecycle::ProxyModeSetRequest = parse(p)?;
            let resp = super::proxy_control::lifecycle::handle_mode_set_rpc(state, caller, req)
                .await
                .map_err(|error| contract_to_rpc(&error))?;
            Ok(serde_json::to_value(resp).unwrap())
        }
        "proxy.exchange.stop" => {
            let caller = require(caller)?;
            let req: super::proxy_control::lifecycle::ProxyExchangeStopRequest = parse(p)?;
            let resp = super::proxy_control::lifecycle::handle_exchange_stop_rpc(state, caller, req)
                .await
                .map_err(|error| contract_to_rpc(&error))?;
            Ok(resp)
        }
        "mcp_hub.grant" => {
            let c = require(caller)?;
            state
                .require_mcp_grant_operator(c)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            let r: McpGrantSetRequest = parse(p)?;
            let out = state
                .mcp_hub_set_grant(c, r, McpGrantEffect::Allow)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "mcp_hub.revoke" => {
            let c = require(caller)?;
            state
                .require_mcp_grant_operator(c)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            let r: McpGrantSetRequest = parse(p)?;
            let out = state
                .mcp_hub_set_grant(c, r, McpGrantEffect::Deny)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "mcp_hub.reset" => {
            let c = require(caller)?;
            state
                .require_mcp_grant_operator(c)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            let r: McpGrantResetRequest = parse(p)?;
            let out = state
                .mcp_hub_reset_grants(c, r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "mcp_hub.list" => {
            let c = require(caller)?;
            state
                .require_mcp_grant_operator(c)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            let r: McpGrantListRequest = parse(p)?;
            let out = state
                .mcp_hub_list_grants(c, r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "mcp_hub.effective" => {
            let c = require(caller)?;
            state
                .require_mcp_grant_operator(c)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            let r: McpGrantEffectiveRequest = parse(p)?;
            let out = state
                .mcp_hub_effective_grants(c, r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "mcp_hub.audit" => {
            let c = require(caller)?;
            state
                .require_mcp_grant_operator(c)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            let r: McpGrantAuditRequest = parse(p)?;
            let out = state
                .mcp_hub_grants_audit(c, r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "mcp_hub.global" => {
            let c = require(caller)?;
            state
                .require_mcp_grant_operator(c)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            let _r: McpGrantGlobalRequest = parse(p)?;
            let out = state
                .mcp_hub_global_grants(c)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "mcp_hub.set_global" => {
            let c = require(caller)?;
            state
                .require_mcp_grant_operator(c)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            let r: McpGrantSetGlobalRequest = parse(p)?;
            let out = state
                .mcp_hub_set_global_grant(c, r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "mcp_hub.migrate_authority" => {
            let c = require(caller)?;
            state
                .require_mcp_grant_operator(c)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            let r: McpGrantMigrateAuthorityRequest = parse(p)?;
            let out = state
                .mcp_hub_migrate_authority(c, r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }

        other => Err(method_not_found(other)),
    }
}

/// A prompt owns its private audit context even when the native receipt settles later.
pub(crate) struct PromptDeliveryEvents {
    pub(crate) tracker: std::sync::Weak<super::delivery_confirmation::DeliveryConfirmationTracker>,
    pub(crate) store: std::sync::Arc<nexus_store::Store>,
    pub(crate) events: crate::daemon::app::WsSink,
    pub(crate) pending: nexus_store::repos::daemon_state::PendingPromptReceipt,
    pub(crate) arm_pending: bool,
    pub(crate) delivered: std::sync::atomic::AtomicBool,
    pub(crate) interrupted: std::sync::atomic::AtomicBool,
    pub(crate) settlement_lock: tokio::sync::Mutex<()>,
    pub(crate) timing: Option<std::sync::Arc<crate::daemon::prompt_timing::PromptTiming>>,
}

#[async_trait::async_trait]
impl nexus_contracts::EventSink for PromptDeliveryEvents {
    async fn emit(&self, event: WsEvent) {
        let _guard = self.settlement_lock.lock().await;
        if self.interrupted.load(std::sync::atomic::Ordering::SeqCst) {
            return;
        }
        if let Some(timing) = &self.timing {
            timing.finish_and_log("confirmed");
        }
        nexus_contracts::EventSink::emit(&self.events, event).await;
        self.delivered
            .store(true, std::sync::atomic::Ordering::SeqCst);
        if self.arm_pending {
            self.clear_pending().await;
        }
        self.confirm_delivered().await;
    }

    async fn input_delivery_unknown(&self, reason: &str) {
        let _guard = self.settlement_lock.lock().await;
        if self.interrupted.load(std::sync::atomic::Ordering::SeqCst) {
            return;
        }
        if let Some(timing) = &self.timing {
            timing.finish_and_log("delivery_uncertain");
        }
        if !self.arm_pending {
            return;
        }
        if let Err(error) = nexus_store::repos::daemon_state::record_delivery_unknown(
            &self.store,
            &self.pending.message_id,
            &self.pending.session,
            &self.pending.harness,
            reason,
        )
        .await
        {
            tracing::error!(%error, session = %self.pending.session, message_id = %self.pending.message_id,
                "could not persist unknown input delivery");
        } else {
            self.clear_pending().await;
        }
    }

    async fn input_interrupted(
        &self,
        mut event: WsEvent,
        reason: &str,
        delivered: bool,
    ) -> Result<(), String> {
        stamp_proven_turn_end_marker(
            &mut event,
            if delivered {
                "_provenBoundary"
            } else {
                "_provenPreWriteSettlement"
            },
        );
        self.settle_interrupted_with_accepted(event, reason, delivered, true)
            .await?;
        Ok(())
    }
}

fn stamp_proven_turn_end_marker(event: &mut WsEvent, marker: &str) {
    if let WsEvent::AgentUpdate {
        kind: AgentUpdateKind::TurnEnd,
        data,
        ..
    } = event
    {
        if let Some(obj) = data.as_object_mut() {
            obj.insert(marker.to_string(), Value::Bool(true));
        }
    }
}

impl PromptDeliveryEvents {
    pub(super) async fn settle_pre_write_interrupted(
        &self,
        mut event: WsEvent,
        reason: &str,
    ) -> Result<(), String> {
        stamp_proven_turn_end_marker(&mut event, "_provenPreWriteSettlement");
        let updated = self
            .settle_interrupted_with_accepted(event, reason, false, false)
            .await?;
        if !updated && !self.was_interrupted() {
            return Err("interrupted prompt settlement did not match an active claim".into());
        }
        Ok(())
    }

    async fn settle_interrupted_with_accepted(
        &self,
        event: WsEvent,
        reason: &str,
        delivered: bool,
        accepted: bool,
    ) -> Result<bool, String> {
        let _guard = self.settlement_lock.lock().await;
        if self.was_interrupted() {
            return Ok(true);
        }
        let updated = self
            .mark_interrupted_with_accepted(reason, delivered, accepted)
            .await?;
        if updated {
            self.interrupted
                .store(true, std::sync::atomic::Ordering::SeqCst);
            if let Some(timing) = &self.timing {
                timing.finish_and_log("interrupted");
            }
            nexus_contracts::EventSink::emit(&self.events, event).await;
            if self.arm_pending {
                self.clear_pending().await;
            }
        }
        Ok(updated)
    }
    pub(super) fn is_armed(&self) -> bool {
        self.arm_pending
    }

    pub(super) fn was_delivered(&self) -> bool {
        self.delivered.load(std::sync::atomic::Ordering::SeqCst)
    }

    pub(crate) fn was_interrupted(&self) -> bool {
        self.interrupted.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn retire(&self, reason: &'static str) {
        if let Some(tracker) = self.tracker.upgrade() {
            tracker.retire_dispatch(&self.pending.command_id, self.pending.attempt, reason);
        }
    }

    pub(super) async fn confirm_delivered(&self) {
        self.retire("delivered");
        let result_json = self.delivered_receipt().to_string();
        if let Err(error) = nexus_store::repos::CommandIntents::new(&self.store)
            .confirm_prompt_delivered(&self.pending.command_id, self.pending.attempt, &result_json)
            .await
        {
            tracing::warn!(
                %error,
                command_id = %self.pending.command_id,
                session = %self.pending.session,
                "could not mark native-queued prompt delivered"
            );
        }
    }

    pub(super) async fn mark_interrupted(
        &self,
        reason: &str,
        native_recorded: bool,
    ) -> Result<bool, String> {
        self.mark_interrupted_with_accepted(reason, native_recorded, true)
            .await
    }

    async fn mark_interrupted_with_accepted(
        &self,
        reason: &str,
        native_recorded: bool,
        accepted: bool,
    ) -> Result<bool, String> {
        let result_json = self
            .interrupted_receipt_with_accepted(native_recorded, accepted)
            .to_string();
        let error_json = json!({
            "code": -32004,
            "reason": "interrupted",
            "message": reason,
        })
        .to_string();
        nexus_store::repos::CommandIntents::new(&self.store)
            .mark_prompt_interrupted(
                &self.pending.command_id,
                self.pending.attempt,
                &result_json,
                &error_json,
                nexus_common::now(),
            )
            .await
            .inspect(|updated| {
                if *updated {
                    self.retire("interrupted");
                }
            })
            .map_err(|error| {
                tracing::warn!(
                    %error,
                    command_id = %self.pending.command_id,
                    session = %self.pending.session,
                    "could not mark interrupted operator prompt"
                );
                error.to_string()
            })
    }

    pub(super) fn interrupted_receipt(&self, native_recorded: bool) -> Value {
        self.interrupted_receipt_with_accepted(native_recorded, true)
    }

    fn interrupted_receipt_with_accepted(&self, native_recorded: bool, accepted: bool) -> Value {
        let delivered = self.delivered.load(std::sync::atomic::Ordering::SeqCst) || native_recorded;
        let mut receipt = json!({
            "accepted": accepted,
            "delivered": delivered,
            "interrupted": true,
            "answered": false,
            "status": "interrupted",
            "sessionId": self.pending.session,
        });
        if !self.pending.message_id.is_empty() {
            receipt["clientMessageId"] = json!(self.pending.message_id);
        }
        receipt
    }

    pub(super) fn delivered_receipt(&self) -> Value {
        if self.pending.message_id.is_empty() {
            json!({
                "delivered": true,
                "sessionId": self.pending.session,
            })
        } else {
            json!({
                "delivered": true,
                "sessionId": self.pending.session,
                "clientMessageId": self.pending.message_id,
            })
        }
    }

    async fn clear_pending(&self) {
        if let Err(error) = self.pending.clear(&self.store).await {
            tracing::warn!(%error, session = %self.pending.session, message_id = %self.pending.message_id,
                "could not close native input receipt");
        }
    }

    pub(super) fn written_receipt(&self) -> Value {
        json!({
            "delivered": false,
            "accepted": true,
            "receipt": "transport_written",
            "sessionId": self.pending.session,
            "clientMessageId": self.pending.message_id,
        })
    }
}

#[cfg(test)]
mod action_params_tests {
    use super::{parse, take_envelope_action_trace_ids};
    use serde_json::json;

    #[test]
    fn stop_and_switch_take_the_id_that_the_command_queue_adds() {
        let mut stop = json!({ "sessionId": "s_1", "actionId": "act-1", "traceId": "act-1" });
        assert_eq!(
            take_envelope_action_trace_ids(&mut stop).as_deref(),
            Some("act-1")
        );
        let parsed: nexus_contracts::StopRequest = parse(&Some(stop)).unwrap();
        assert_eq!(parsed.session_id.0, "s_1");

        let mut foreign = json!({ "sessionId": "s_1", "force": true });
        assert_eq!(take_envelope_action_trace_ids(&mut foreign), None);
        assert!(parse::<nexus_contracts::StopRequest>(&Some(foreign)).is_err());
    }
}

#[cfg(test)]
mod pre_write_settlement_tests {
    use super::{
        apply_owner_profile_update, read_shared_owner_email, resolve_dm_recipient_availability,
        settle_tracked_interrupted, AppState, Caller, OwnerProfileUpdateParams,
        PromptDeliveryEvents,
    };
    use crate::daemon::core_events::{CoreEventFilter, CoreEventHub, SubscriberDelivery};
    use crate::daemon::gateway_stream_socket::{GatewayStreamFrame, GatewayStreamPublisher};
    use crate::daemon::services::ws_sink::WsSink;
    use nexus_contracts::{AgentUpdateKind, EventSink, SessionId, WsEvent};
    use nexus_store::repos::daemon_state::PendingPromptReceipt;
    use nexus_store::repos::{
        AgentRuntimes, Agents, CommandIntents, NewAgent, NewAgentRuntime, NewCommandIntent,
        NewSession, Sessions,
    };
    use nexus_store::Store;
    use serde_json::{json, Value};
    use std::collections::HashSet;
    use std::sync::atomic::AtomicBool;
    use std::sync::{Arc, Weak};

    async fn setup_claimed_prompt(
        store: &Arc<Store>,
        ws: &WsSink,
        agent_id: &str,
        session_id: &SessionId,
        command_id: &str,
        client_message_id: &str,
    ) -> Arc<PromptDeliveryEvents> {
        let repo = CommandIntents::new(store);
        repo.insert_pending(NewCommandIntent {
            command_id: command_id.to_string(),
            kind: nexus_store::command_kinds::harness::PROMPT.to_string(),
            project: "default".to_string(),
            caller_name: "operator".to_string(),
            caller_session_id: Some("local-operator".to_string()),
            caller_runtime_id: Some("local-operator".to_string()),
            caller_agent_id: None,
            caller_principal_id: None,
            caller_client_key: None,
            caller_kind: Some("human".to_string()),
            caller_tier: Some("admin".to_string()),
            idempotency_key: None,
            request_json: json!({
                "name": "worker",
                "agentId": agent_id,
                "expectedSessionId": session_id.0,
                "sessionId": session_id.0,
                "text": "interrupted before write",
                "clientMessageId": client_message_id,
            })
            .to_string(),
            created_at: nexus_common::now(),
        })
        .await
        .unwrap();
        let claim = repo
            .claim_next_kind(
                nexus_common::now(),
                60_000,
                nexus_store::command_kinds::harness::PROMPT,
            )
            .await
            .unwrap()
            .unwrap();
        assert!(repo
            .mark_prompt_started_for_claim(&claim, nexus_common::now())
            .await
            .unwrap());
        let pending = PendingPromptReceipt {
            command_id: claim.command_id.clone(),
            attempt: claim.attempts,
            message_id: client_message_id.to_string(),
            session: session_id.0.clone(),
            harness: "claude".to_string(),
        };
        pending.arm(store).await.unwrap();
        Arc::new(PromptDeliveryEvents {
            tracker: Weak::new(),
            store: store.clone(),
            events: ws.clone(),
            pending,
            arm_pending: true,
            delivered: AtomicBool::new(false),
            interrupted: AtomicBool::new(false),
            settlement_lock: tokio::sync::Mutex::new(()),
            timing: None,
        })
    }

    async fn setup_store_and_session(agent_id: &str, session_id: &SessionId) -> Arc<Store> {
        let store = Arc::new(Store::open(":memory:").await.unwrap());
        store.migrate().await.unwrap();
        Agents::new(&store)
            .create(NewAgent {
                agent_id: agent_id.to_string(),
                project: "default".to_string(),
                name: Some("worker".to_string()),
                default_harness: Some("claude".to_string()),
                role: None,
                tier: Some("agent".to_string()),
                owner: None,
            })
            .await
            .unwrap();
        AgentRuntimes::new(&store)
            .create(NewAgentRuntime {
                runtime_id: session_id.0.clone(),
                agent_id: agent_id.to_string(),
                harness: "claude".to_string(),
                cwd: None,
                transport: Some("pty".to_string()),
                presence: Some("online".to_string()),
                active: true,
            })
            .await
            .unwrap();
        Sessions::new(&store)
            .create(NewSession {
                session_id: session_id.clone(),
                name: Some("worker".to_string()),
                agent: Some("claude".to_string()),
                kind: "agent".to_string(),
                role: None,
                tier: "agent".to_string(),
                harness_session_id: None,
                client_key: None,
                cwd: None,
                project: "default".to_string(),
                transport: Some("pty".to_string()),
            })
            .await
            .unwrap();
        store
            .conn
            .execute(
                "UPDATE sessions SET agent_id = ?1, presence = 'online' WHERE session_id = ?2",
                libsql::params![agent_id, session_id.0.clone()],
            )
            .await
            .unwrap();
        store
    }

    #[tokio::test]
    async fn pre_write_interrupted_settlement_reaches_gateway_and_ws_on_idle_lane() {
        let session = SessionId("s_pre_write_idle".into());
        let store = setup_store_and_session("ag_pre_write_idle", &session).await;

        let hub = Arc::new(CoreEventHub::new());
        let gw = GatewayStreamPublisher::new(64);
        let mut gw_rx = gw.subscribe();
        let ws = WsSink::new(64, Some(store.clone())).with_gateway_stream(gw);
        ws.attach_core_events(hub.clone());
        let mut ws_rx = ws.subscribe();
        let (live_sub, _) = hub.subscribe(CoreEventFilter {
            events: ["live.piece"].into_iter().map(str::to_string).collect::<HashSet<_>>(),
            sessions: None,
            agents: None,
        });

        // 1. Real pre-write interrupted prompt settlement on an idle lane MUST reach Gateway & WS.
        let tracked = Some(
            setup_claimed_prompt(
                &store,
                &ws,
                "ag_pre_write_idle",
                &session,
                "cmd_pre_write_idle",
                "cm_pre_write_idle",
            )
            .await,
        );
        settle_tracked_interrupted(&tracked, &session, "cm_pre_write_idle")
            .await
            .unwrap();

        let mut gw_turn_ends = Vec::new();
        while let Ok(frame) = gw_rx.try_recv() {
            if let GatewayStreamFrame::AgentUpdate {
                kind: AgentUpdateKind::TurnEnd,
                data,
                ..
            } = frame
            {
                gw_turn_ends.push(data);
            }
        }
        assert_eq!(
            gw_turn_ends.len(),
            1,
            "pre-write interrupted settlement must reach Gateway on an idle lane"
        );
        assert_eq!(gw_turn_ends[0]["status"], "interrupted");
        assert_eq!(gw_turn_ends[0]["clientMessageId"], "cm_pre_write_idle");
        assert_eq!(gw_turn_ends[0]["pieceSeq"], 1);
        assert_eq!(gw_turn_ends[0]["pieceCount"], 1);
        assert!(gw_turn_ends[0]["turnId"].is_string());
        assert!(gw_turn_ends[0].get("_provenBoundary").is_none());
        assert!(gw_turn_ends[0].get("_provenPreWriteSettlement").is_none());

        let mut ws_turn_ends = Vec::new();
        while let Ok(notif) = ws_rx.try_recv() {
            if let Some(Ok(WsEvent::AgentUpdate {
                kind: AgentUpdateKind::TurnEnd,
                data,
                ..
            })) = notif.params.map(serde_json::from_value::<WsEvent>)
            {
                ws_turn_ends.push(data);
            }
        }
        assert_eq!(
            ws_turn_ends.len(),
            1,
            "pre-write interrupted settlement must reach WS subscribers on an idle lane"
        );
        assert_eq!(ws_turn_ends[0]["clientMessageId"], "cm_pre_write_idle");

        let mut live_turn_ends = Vec::new();
        while let Ok(delivery) =
            tokio::time::timeout(std::time::Duration::from_millis(30), live_sub.next()).await
        {
            if let SubscriberDelivery::Frame { frame, .. } = delivery {
                let wire: Value = frame.to_wire_json(1);
                if wire["event"] == "live.piece" && wire["data"]["pieceKind"] == "turn_end" {
                    live_turn_ends.push(wire);
                }
            }
        }
        assert_eq!(live_turn_ends.len(), 1);

        // 2. A stray untagged interrupted TurnEnd on the idle lane MUST still be dropped.
        ws.emit(WsEvent::AgentUpdate {
            session_id: session.clone(),
            kind: AgentUpdateKind::TurnEnd,
            data: json!({
                "status": "interrupted",
                "reason": "interrupted",
                "clientMessageId": "cm_stray_idle",
            }),
        })
        .await;
        assert!(
            gw_rx.try_recv().is_err(),
            "stray untagged TurnEnd on an idle lane must remain dropped"
        );
        assert!(ws_rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn pre_write_interrupted_settlement_does_not_seal_unrelated_active_turn() {
        let session = SessionId("s_pre_write_active".into());
        let store = setup_store_and_session("ag_pre_write_active", &session).await;

        let gw = GatewayStreamPublisher::new(64);
        let mut gw_rx = gw.subscribe();
        let ws = WsSink::new(64, Some(store.clone())).with_gateway_stream(gw);

        // Start an unrelated foreground turn.
        ws.emit(WsEvent::AgentUpdate {
            session_id: session.clone(),
            kind: AgentUpdateKind::Text,
            data: json!({ "text": "active reply in flight" }),
        })
        .await;
        let active_turn_id = ws
            .active_foreground_turn_id(&session)
            .expect("active foreground turn must exist");

        // Settle a separate queued prompt interrupted before write while the foreground turn runs.
        let tracked = Some(
            setup_claimed_prompt(
                &store,
                &ws,
                "ag_pre_write_active",
                &session,
                "cmd_pre_write_queued",
                "cm_pre_write_queued",
            )
            .await,
        );
        settle_tracked_interrupted(&tracked, &session, "cm_pre_write_queued")
            .await
            .unwrap();

        // Active foreground turn must stay open and active!
        assert_eq!(
            ws.active_foreground_turn_id(&session).as_deref(),
            Some(active_turn_id.as_str()),
            "pre-write settlement for another prompt must never seal an unrelated active turn"
        );
        assert_eq!(ws.is_foreground_turn_active(&session.0), Some(true));

        let mut settled_ends = Vec::new();
        while let Ok(frame) = gw_rx.try_recv() {
            if let GatewayStreamFrame::AgentUpdate {
                kind: AgentUpdateKind::TurnEnd,
                data,
                ..
            } = frame
            {
                settled_ends.push(data);
            }
        }
        assert_eq!(settled_ends.len(), 1);
        assert_eq!(settled_ends[0]["clientMessageId"], "cm_pre_write_queued");
        assert_ne!(settled_ends[0]["turnId"].as_str(), Some(active_turn_id.as_str()));

        // Active foreground turn still completes cleanly afterward.
        ws.emit(WsEvent::AgentUpdate {
            session_id: session.clone(),
            kind: AgentUpdateKind::TurnEnd,
            data: json!({ "status": "completed" }),
        })
        .await;
        assert!(ws.active_foreground_turn_id(&session).is_none());
        assert!(ws.is_foreground_turn_sealed(&session, &active_turn_id));
    }

    #[tokio::test]
    async fn owner_profile_update_distinguishes_set_omitted_and_explicit_null_email() {
        let store = nexus_store::Store::open(":memory:").await.unwrap();
        store.migrate().await.unwrap();
        store
            .identity_conn()
            .execute(
                "INSERT INTO agents(agent_id, project, name, created_at, role, metadata_json) \
                 VALUES ('h_op1', 'default', 'operator', 100, 'owner', '{}')",
                (),
            )
            .await
            .unwrap();

        let set_params: OwnerProfileUpdateParams =
            serde_json::from_value(json!({ "email": "op@example.com", "shareEmailWithPeers": true }))
                .unwrap();
        let after_set = apply_owner_profile_update(&store, set_params, 100, |n| Ok(n.to_string()))
            .await
            .unwrap();
        assert_eq!(after_set["email"], json!("op@example.com"));
        assert_eq!(after_set["shareEmailWithPeers"], json!(true));

        let omit_params: OwnerProfileUpdateParams =
            serde_json::from_value(json!({ "name": "Renamed Owner" })).unwrap();
        let after_omit =
            apply_owner_profile_update(&store, omit_params, 200, |n| Ok(n.to_string()))
                .await
                .unwrap();
        assert_eq!(after_omit["name"], json!("Renamed Owner"));
        assert_eq!(after_omit["renamed"], json!(true));
        assert_eq!(after_omit["email"], json!("op@example.com"));
        assert_eq!(after_omit["shareEmailWithPeers"], json!(true));

        let clear_params: OwnerProfileUpdateParams =
            serde_json::from_value(json!({ "email": null })).unwrap();
        let after_clear =
            apply_owner_profile_update(&store, clear_params, 300, |n| Ok(n.to_string()))
                .await
                .unwrap();
        assert_eq!(after_clear["email"], Value::Null);
        let stored = nexus_store::repos::OwnerProfile::new(&store)
            .get("h_op1")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stored.email, None);
        assert_eq!(stored.share_email_with_peers, true);

        let rev_before_fail = after_clear["revision"].as_i64().unwrap();
        let fail_params: OwnerProfileUpdateParams = serde_json::from_value(json!({
            "name": "Should Roll Back",
            "displayName": "Rolled Back Display",
            "avatar": { "kind": "identicon", "seed": "rb-seed" },
            "email": "rolledback@example.com",
            "shareEmailWithPeers": false,
            "expectedRevision": rev_before_fail,
        }))
        .unwrap();
        let err = apply_owner_profile_update(&store, fail_params, 400, |_| {
            Err(nexus_common::NexusError::Io(
                "simulated write_name failure".into(),
            ))
        })
        .await
        .expect_err("write_name failure must roll back entire profile update");
        assert!(err.to_string().contains("simulated write_name failure"));

        // Verify ZERO partial writes across agents.name, metadata_json, metadata_revision, and owner_profile.
        let mut rows = store
            .identity_conn()
            .query(
                "SELECT name, metadata_json, metadata_revision FROM agents WHERE agent_id = 'h_op1'",
                (),
            )
            .await
            .unwrap();
        let row = rows.next().await.unwrap().unwrap();
        assert_eq!(row.get::<String>(0).unwrap(), "Renamed Owner");
        assert_eq!(row.get::<i64>(2).unwrap(), rev_before_fail);
        let meta: Value =
            serde_json::from_str(&row.get::<String>(1).unwrap()).unwrap();
        assert!(meta.get("displayName").is_none());
        assert!(meta.get("avatar").is_none());
        let after_fail_profile = nexus_store::repos::OwnerProfile::new(&store)
            .get("h_op1")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(after_fail_profile.email, None);
        assert_eq!(after_fail_profile.share_email_with_peers, true);
    }

    #[tokio::test]
    async fn read_shared_owner_email_respects_consent_and_out_of_band_revocation() {
        let store = nexus_store::Store::open(":memory:").await.unwrap();
        store.migrate().await.unwrap();
        store
            .identity_conn()
            .execute(
                "INSERT INTO agents(agent_id, project, name, created_at, role, metadata_json) \
                 VALUES ('h_op1', 'default', 'operator', 100, 'owner', '{}')",
                (),
            )
            .await
            .unwrap();

        assert_eq!(read_shared_owner_email(&store).await.unwrap(), None);

        let repo = nexus_store::repos::OwnerProfile::new(&store);
        repo.upsert("h_op1", Some("op@example.com"), false, 100)
            .await
            .unwrap();
        assert_eq!(read_shared_owner_email(&store).await.unwrap(), None);

        repo.upsert("h_op1", Some("op@example.com"), true, 200)
            .await
            .unwrap();
        assert_eq!(
            read_shared_owner_email(&store).await.unwrap().as_deref(),
            Some("op@example.com")
        );

        // Simulate an out-of-band update disabling peer sharing directly in core.
        repo.upsert("h_op1", Some("op@example.com"), false, 300)
            .await
            .unwrap();
        assert_eq!(read_shared_owner_email(&store).await.unwrap(), None);
    }

    #[tokio::test]
    async fn resolve_dm_recipient_availability_returns_none_on_store_error() {
        let store = Arc::new(Store::open(":memory:").await.unwrap());
        // Intentionally skip migrations so `sessions` lookup returns a DB error, not Ok(None).
        let state = AppState::wire(store, &nexus_common::Config::default());
        let caller = Caller {
            agent_id: Some(nexus_contracts::AgentId("a_sender_err_test".into())),
            session: SessionId("s_sender_err_test".into()),
            name: "sender-err".into(),
            project: "default".into(),
            tier: nexus_contracts::Tier::Agent,
            locality: Default::default(),
            access: None,
            principal_id: None,
        };
        let by_name =
            resolve_dm_recipient_availability(&state, &caller, Some("missing-due-to-err"), None, false)
                .await;
        assert!(
            by_name.is_none(),
            "store error on name lookup must return None, not stopped: {by_name:?}"
        );
        let aid = nexus_contracts::AgentId("a_missing_due_to_err".into());
        let by_aid =
            resolve_dm_recipient_availability(&state, &caller, Some("x"), Some(&aid), false).await;
        assert!(
            by_aid.is_none(),
            "store error on agent_id lookup must return None, not stopped: {by_aid:?}"
        );
    }

    #[tokio::test]
    async fn resolve_dm_recipient_availability_maps_not_responding_suppresses_repeat_and_recovers() {
        let store = Arc::new(Store::open(":memory:").await.unwrap());
        store.migrate().await.unwrap();
        let state = AppState::wire(store.clone(), &nexus_common::Config::default());
        let recipient_sid = SessionId("s_nr_recipient_avail".into());
        Sessions::new(&store)
            .create(nexus_store::repos::NewSession {
                session_id: recipient_sid.clone(),
                name: Some("nr-target".into()),
                agent: Some("other".into()),
                kind: "agent".into(),
                role: None,
                tier: "agent".into(),
                harness_session_id: None,
                client_key: Some("ck_nr_target".into()),
                cwd: None,
                project: "default".into(),
                transport: Some("pty".into()),
            })
            .await
            .unwrap();
        Sessions::new(&store)
            .set_presence(&recipient_sid, nexus_contracts::Presence::NotResponding)
            .await
            .unwrap();

        let caller = Caller {
            agent_id: Some(nexus_contracts::AgentId("a_sender_nr_test".into())),
            session: SessionId("s_sender_nr_test".into()),
            name: "sender-nr".into(),
            project: "default".into(),
            tier: nexus_contracts::Tier::Agent,
            locality: Default::default(),
            access: None,
            principal_id: None,
        };

        // First DM while Presence::NotResponding ("not_responding") surfaces unsuppressed "unreachable".
        let first =
            resolve_dm_recipient_availability(&state, &caller, Some("nr-target"), None, false)
                .await
                .expect("not_responding recipient must return availability notice");
        assert_eq!(first.state, "unreachable");
        assert_eq!(first.until, None);
        assert!(!first.suppressed);

        // Repeat DM in the same pause is suppressed.
        let second =
            resolve_dm_recipient_availability(&state, &caller, Some("nr-target"), None, false)
                .await
                .expect("repeat not_responding DM must still carry availability metadata");
        assert_eq!(second.state, "unreachable");
        assert!(second.suppressed);

        // Recovery clears availability notice and resets suppression.
        Sessions::new(&store)
            .set_presence(&recipient_sid, nexus_contracts::Presence::Online)
            .await
            .unwrap();
        assert!(
            resolve_dm_recipient_availability(&state, &caller, Some("nr-target"), None, false)
                .await
                .is_none()
        );

        // A new NotResponding pause generates a fresh unsuppressed notice.
        Sessions::new(&store)
            .set_presence(&recipient_sid, nexus_contracts::Presence::NotResponding)
            .await
            .unwrap();
        let after_recovery =
            resolve_dm_recipient_availability(&state, &caller, Some("nr-target"), None, false)
                .await
                .expect("subsequent not_responding pause must notify again");
        assert_eq!(after_recovery.state, "unreachable");
        assert!(!after_recovery.suppressed);
    }
}
