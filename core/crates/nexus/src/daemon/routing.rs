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
    is_remote_qualified_name, validate_send_request, AckRequest, AckThreadsRequest,
    AdminAssignRequest, AdminGroupAssignRequest, AdminRenameRequest, AgentAccessGrantRequest,
    AgentAccessRevokeRequest, AgentCreateRequest, AgentCredentialCreateRequest,
    AgentCredentialRevokeRequest, AgentListRequest, AgentOwnerTransferRequest,
    AgentRuntimeListRequest, AgentShowRequest, AgentUpdateKind, ArchiveThreadRequest,
    AssignProjectRequest, AssignRoleRequest, Caller, ChannelRequest, ConsumeRequest, ContractError,
    CreateThreadRequest, DeleteThreadRequest, DlqEntry, DlqListRequest, DlqListResponse,
    DlqMutationResponse, DlqPurgeRequest, DlqRequeueRequest, GrantTierRequest, HistoryRequest,
    InboxSubscribeRequest, InboxSubscribeResponse, InboxSubscriptionAckRequest,
    InboxSubscriptionBatch, InboxSubscriptionNextRequest, InboxSubscriptionNextResponse,
    InboxSubscriptionStatusResponse, InboxUnsubscribeRequest, InterruptRequest, InterruptResponse,
    JoinThreadRequest, LeaveThreadRequest, McpGrantAuditRequest, McpGrantEffect,
    McpGrantEffectiveRequest, McpGrantListRequest, McpGrantResetRequest, McpGrantSetRequest,
    MemberListRequest, MessageMetadataMergeRequest, MetadataGetRequest, MetadataSetRequest,
    MonitorRequest, NexusBatch, NotifyRequest, NotifySendRequest, NotifyTarget, PushRequest,
    ReadRequest, RegisterRequest, RemoveRequest, RemoveResponse, RenameThreadRequest, Request,
    Response, RouteForwardRequest, RpcError, SearchRequest, SendRequest, SourceRef,
    SourceRegisterRequest, SpawnRequest, StatusRequest, SteerRequest, SubscribeRequest,
    ThreadMembersRequest, Tier, UnsubscribeRequest, WsEvent,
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

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct AttachLifecycleRequest {
    session_id: nexus_contracts::SessionId,
}

fn bad_request(message: impl Into<String>) -> ContractError {
    ContractError {
        code: nexus_contracts::codes::INVALID_PARAMS,
        message: message.into(),
    }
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

/// Exact selectors authorize dispatch against existing identity, never resurrection.
/// Enforce the shared T-1184 idleness guard for background-work-gated actions (such as native
/// compaction): refuse when live subagents or background processes are still running.
async fn ensure_no_live_background_work_for_idle_action(
    state: &AppState,
    session: &nexus_contracts::SessionId,
) -> Result<(), RpcError> {
    let os_pid = nexus_store::repos::AgentRuntimes::new(&state.store)
        .find_by_runtime_id(&session.0)
        .await
        .map_err(|error| contract_to_rpc(&error.to_contract_error()))?
        .and_then(|rt| rt.os_pid)
        .and_then(|pid| u32::try_from(pid).ok())
        .filter(|pid| *pid > 0);
    if crate::daemon::idle::has_live_background_work(&state.subagents, &session.0, os_pid) {
        return Err(contract_to_rpc(&nexus_contracts::ContractError {
            code: nexus_contracts::codes::CONFLICT,
            message: crate::daemon::idle::BACKGROUND_WORK_BUSY_CONFLICT.into(),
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

/// Model controls, including rejected steer/queue attempts, must never revive a headed session.
async fn resolve_prompt_or_steer_row(
    state: &AppState,
    caller: &Caller,
    agent_id: Option<&nexus_contracts::AgentId>,
    name: &str,
    expected: Option<&nexus_contracts::SessionId>,
    expected_runtime_id: Option<&str>,
    text: &str,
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
    let session = resolve_session_dispatch_target(
        state,
        caller,
        agent_id,
        name,
        expected,
        expected_runtime_id,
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
    let id = req.id.clone();
    // Launch can descend through cold revival into native process setup. Do not stack
    // that path beneath the large general registry's poll frame. Both handlers remain
    // one awaited operation with the same borrowed owner/attempt and cancellation lifetime.
    let result = match req.method.as_str() {
        "launch" | "admin.spawn" => Box::pin(route_launch(state, &caller, &req)).await,
        "revive" => Box::pin(route_revive(state, &caller, &req)).await,
        "recoverySnapshot" | "recover" => Box::pin(route_recovery(state, &caller, &req)).await,
        "switchMode" => Box::pin(route_switch_mode(state, &caller, &req)).await,
        "restart" => Box::pin(route_restart(state, &caller, &req)).await,
        "stop" => Box::pin(route_stop(state, &caller, &req)).await,
        "prompt" => Box::pin(route_prompt(state, &caller, &req, attempt)).await,
        "steer" => Box::pin(route_steer(state, &caller, &req, attempt)).await,
        "interrupt" => Box::pin(route_interrupt(state, &caller, &req)).await,
        _ => {
            Box::pin(route_request_inner(
                state,
                &caller,
                &req,
                attempt,
                sender_kind,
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
    require_operator_authority(state, caller, "restart").await?;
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
    let response = state
        .restart_runtime(&request.session_id, request.launch_config.as_ref())
        .await
        .map_err(|error| contract_to_rpc(&error))?;
    Ok(serde_json::to_value(response).unwrap())
}

/// Exact-session operator stop: `admin.remove --kill` teardown that keeps grants and identity.
async fn route_stop(
    state: &AppState,
    caller: &Option<Caller>,
    req: &Request,
) -> Result<Value, RpcError> {
    let caller = require_operator_authority(state, caller, "stop").await?;
    let request: nexus_contracts::StopRequest = parse(&req.params)?;
    let response = state
        .stop_agent_session(caller, &request.session_id)
        .await
        .map_err(|error| contract_to_rpc(&error))?;
    Ok(serde_json::to_value(response).unwrap())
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
    )
    .await?;
    let session = row.session_id.clone();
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
        Some(PromptSlashAction::NativeCompact) => {
            ensure_no_live_background_work_for_idle_action(state, &session).await?;
            state
                .prompt_entry_before_shutdown(attempt, state.agent.compact(&session))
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
    if attempt.is_some_and(|a| a.allows_transport_acceptance())
        && row.transport.as_deref() == Some("acp")
    {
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
    let captured_binding_epoch = daemon_state
        .runtime_binding_epoch(&session.0)
        .await
        .ok()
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
    let admission = state
        .prompt_entry_before_shutdown(attempt, async {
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
    let r: SteerRequest = parse(p)?;
    let row = resolve_prompt_or_steer_row(
        state,
        c,
        r.agent_id.as_ref(),
        &r.name,
        r.expected_session_id.as_ref(),
        expected_runtime_id.as_deref(),
        &r.text,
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
    let mut response = state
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
        .map_err(|e| contract_to_rpc(&e))?;
    response.session_id = Some(session);
    Ok(serde_json::to_value(response).unwrap())
}

#[inline(never)]
async fn route_interrupt(
    state: &AppState,
    caller: &Option<Caller>,
    req: &Request,
) -> Result<Value, RpcError> {
    let p = &req.params;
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
    prompt_target_row_by_session(state, &session).await?;
    let request_fallback = serde_json::to_string(&req.id).unwrap_or_default();
    let diagnostic = super::app::stop_observation::StopDiagnostic::new(
        &session,
        r.client_message_id.as_deref().unwrap_or(&request_fallback),
    );
    diagnostic.record("stop.dispatch");
    let cancelled_now = nexus_common::now();
    let _stop_guard = {
        let _claim_and_ingress_fence = state.store.write_lock().lock_owned().await;
        let guard = state.begin_session_stop(&session.0);
        nexus_store::repos::CommandIntents::new(&state.store)
            .cancel_pending_prompts_for_session_under_write_lock(&session.0, cancelled_now)
            .await
            .map_err(|error| contract_to_rpc(&error.to_contract_error()))?;
        guard
    };
    let obs = state.agent.observe_turn(&session);
    if obs.state == nexus_contracts::TurnState::VerifiedIdle {
        diagnostic.record("stop.already_idle");
        return Ok(serde_json::to_value(InterruptResponse {
            interrupted: false,
            held: Some(true),
            reason: Some("idle".into()),
            session_id: Some(session),
        })
        .unwrap());
    }
    if !state.allow_interrupt_now(&session) {
        diagnostic.record("stop.repeat_cooldown");
        return Ok(serde_json::to_value(InterruptResponse {
            interrupted: false,
            held: Some(true),
            reason: Some("repeat_cooldown".into()),
            session_id: Some(session),
        })
        .unwrap());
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
        // Not sent (a model switch holds the lane, the binding moved): Stop can be
        // pressed again at once.
        state.refund_interrupt(&session);
        return Err(contract_to_rpc(&error));
    }
    diagnostic.record("stop.adapter_acknowledged");
    observation_watch.retain();
    Ok(serde_json::to_value(InterruptResponse {
        interrupted: true,
        held: None,
        reason: None,
        session_id: Some(session),
    })
    .unwrap())
}

/// Inner registry: returns the success `Value` or an `RpcError`. Splitting it keeps the `match`
/// arms terse (each ends in a serialized success value).
async fn route_request_inner(
    state: &AppState,
    caller: &Option<Caller>,
    req: &Request,
    _attempt: Option<&crate::daemon::command_worker::PromptAttempt>,
    sender_kind: Option<nexus_contracts::Kind>,
) -> Result<Value, RpcError> {
    let p = &req.params;
    match req.method.as_str() {
        // ---- Unauthenticated ----
        "register" => {
            let r: RegisterRequest = parse(p)?;
            let project = r.project.clone();
            let name = r.name.clone();
            let out = state
                .identity
                .register(r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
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
            // Revive any DEAD recipient so a routed notification wakes a dead agent — the SAME
            // mechanism as DMs/threads. `ensure_harness_live` resolves the name across projects and
            // its respawn re-rings the drain, so the just-ingested notification lands once the
            // harness is back. No-op for live agents / non-agents.
            if !state.is_startup_revive_degraded() {
                for name in &out.routed_to {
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
            let out = state.set_entity_metadata(c, r).await?;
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

        // ---- Bus / realtime ----
        method if method.starts_with("bus.") => {
            let c = require(caller)?;
            Box::pin(super::consumer_bus::route(
                state,
                c,
                &method[4..],
                p.clone().unwrap_or_else(|| json!({})),
                sender_kind,
            ))
            .await
        }
        "send" => {
            let c = require(caller)?;
            let expected_thread_id = extract_expected_thread_id(p.as_ref())?;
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
            if let Some((name, agent_id)) = &dm_target {
                state
                    .hold_cold_dm_target(name.as_deref(), agent_id.as_ref())
                    .await;
            }
            let out = state
                .bus
                .send_with_expected_thread_id_and_kind(
                    c,
                    r,
                    expected_thread_id.clone(),
                    sender_kind,
                )
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            if let Some((name, agent_id)) = dm_target {
                let to_label = name
                    .as_deref()
                    .or_else(|| agent_id.as_ref().map(|id| id.0.as_str()))
                    .unwrap_or("-");
                crate::daemon::delivery_timeline::log_accepted(
                    &out.message_id.0,
                    &c.name,
                    to_label,
                    "dm",
                );
                state.wake_dm_agent(name, agent_id, c.project.clone(), out.message_id.clone());
            }
            if let Some(thread) = post_thread {
                crate::daemon::delivery_timeline::log_accepted(
                    &out.message_id.0,
                    &c.name,
                    &thread,
                    "thread",
                );
                state
                    .wake_thread_agents_checked(
                        &thread,
                        expected_thread_id.as_deref(),
                        &c.project,
                        &c.name,
                        &out.message_id,
                    )
                    .await;
            }
            Ok(serde_json::to_value(out).unwrap())
        }
        // NATIVE context compaction — same resolve+revive spine as `prompt`, but the
        // transport runs the REAL operation (structured app-server RPC `thread/compact/start`;
        // headed PTY types `/compact`). Transports without a compact verb error loudly instead of
        // injecting literal text the model would just read as chat.
        "compact" => {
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
            ensure_no_live_background_work_for_idle_action(state, &session).await?;
            state
                .agent
                .compact(&session)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(nexus_contracts::CompactResponse {
                started: true,
                session_id: Some(session),
            })
            .unwrap())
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
            state
                .bus
                .create_thread(c, r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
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
            Ok(Value::Null)
        }
        "thread.leave" => {
            let c = require(caller)?;
            let r: LeaveThreadRequest = parse(p)?;
            state
                .bus
                .leave_thread(c, r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(Value::Null)
        }
        "thread.archive" => {
            let c = require(caller)?;
            let r: ArchiveThreadRequest = parse(p)?;
            state
                .bus
                .archive_thread(c, r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(Value::Null)
        }
        "thread.delete" => {
            let c = require(caller)?;
            let r: DeleteThreadRequest = parse(p)?;
            state
                .bus
                .delete_thread(c, r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(Value::Null)
        }
        "thread.rename" => {
            let c = require_user_reach(caller)?;
            let r: RenameThreadRequest = parse(p)?;
            state
                .bus
                .rename_thread(c, r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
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
            Ok(Value::Null)
        }
        "thread.removeMember" => {
            let c = require(caller)?;
            let expected_thread_id = extract_expected_thread_id(p.as_ref())?;
            let r: nexus_contracts::ThreadMemberRequest = parse(p)?;
            state
                .bus
                .remove_thread_member_checked(c, r, expected_thread_id)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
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
            let out = state
                .search
                .search(c, r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "history" => {
            require_gateway_read(state, "history")?;
            let c = require(caller)?;
            let r: HistoryRequest = parse(p)?;
            let out = state
                .search
                .history(c, r)
                .await
                .map_err(|e| contract_to_rpc(&e))?;
            Ok(serde_json::to_value(out).unwrap())
        }
        "read" => {
            require_gateway_read(state, "read")?;
            let c = require(caller)?;
            let r: ReadRequest = parse(p)?;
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
            let name = state
                .evict_agent(r.agent_id.as_ref(), &r.name, &c.project)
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
            let out = state
                .delete_agent(c, r.agent_id.as_ref(), &r.name)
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

        other => Err(method_not_found(other)),
    }
}

/// A prompt owns its private audit context even when the native receipt settles later.
pub(crate) struct PromptDeliveryEvents {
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
        event: WsEvent,
        reason: &str,
        delivered: bool,
    ) -> Result<(), String> {
        self.settle_interrupted_with_accepted(event, reason, delivered, true)
            .await?;
        Ok(())
    }
}

impl PromptDeliveryEvents {
    pub(super) async fn settle_pre_write_interrupted(
        &self,
        event: WsEvent,
        reason: &str,
    ) -> Result<(), String> {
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

    pub(super) async fn confirm_delivered(&self) {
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
