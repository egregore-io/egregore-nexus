//! Typed remote owner-device authority enforcement for daemon IPC and the command worker.
//!
//! Enforces policy enablement, monotonic policy/grant/epoch revisions, status, scopes,
//! bounded operate TTL, action allowlists, and deny-wins resource grants directly against
//! `nexus.db` (`remote_device_policy` and `remote_devices`) at BOTH IPC acceptance and
//! command-worker final effect permit.

use nexus_contracts::{
    codes, Caller, ContractError, DaemonIpcCaller, DeviceCallerAuthority, Kind, Locality,
    SessionId, Tier,
};
use nexus_store::repos::{AgentRuntimes, Agents, RoutingThreads, Sessions, Threads};
use nexus_store::{RemoteDevicePolicyRow, RemoteDeviceResources, RemoteDeviceRow, Store};
use serde_json::Value;

/// Verified remote-device caller context produced by [`verify_remote_device_authority`].
#[derive(Debug, Clone)]
pub(crate) struct VerifiedDeviceAuthority {
    pub(crate) caller: Caller,
    pub(crate) device: RemoteDeviceRow,
    pub(crate) policy: RemoteDevicePolicyRow,
    pub(crate) authority: DeviceCallerAuthority,
}

/// Returns true only when `caller` carries the exact synthesized remote-device shape.
pub(crate) fn is_verified_device_caller(caller: &Caller) -> bool {
    caller.tier == Tier::Agent
        && caller.locality == Locality::External
        && caller.agent_id.is_none()
        && caller.access.as_deref() == Some("device")
        && caller.session.0.starts_with("dvs_")
        && caller.session.0.len() > 4
        && caller
            .principal_id
            .as_deref()
            .is_some_and(|p| p.starts_with("device:") && p.len() > 7)
}

/// Single authoritative verification gate for remote-device IPC queries, command acceptance,
/// and command-worker final effect permit.
pub(crate) async fn verify_remote_device_authority(
    store: &Store,
    evidence: &DaemonIpcCaller,
    kind_or_method: &str,
    params: &Value,
    now_ms: i64,
) -> Result<VerifiedDeviceAuthority, ContractError> {
    let auth = evidence
        .device_authority
        .as_ref()
        .ok_or_else(|| forbidden("missing_device_authority: caller has no deviceAuthority"))?;

    if evidence.client_key.is_some() {
        return Err(forbidden(
            "invalid_device_caller: device caller must not carry clientKey",
        ));
    }
    if evidence.kind != Kind::Human {
        return Err(forbidden(
            "invalid_device_caller: device caller kind must be human",
        ));
    }
    if evidence.tier != Tier::Agent {
        return Err(forbidden(
            "device_admin_tier_forbidden: device caller tier must be agent, never admin",
        ));
    }
    if evidence.locality != Locality::External {
        return Err(forbidden(
            "invalid_device_caller: device caller locality must be external",
        ));
    }
    if evidence.agent_id.is_some() {
        return Err(forbidden(
            "invalid_device_caller: device caller must not carry agentId",
        ));
    }
    let device_id = auth.device_id.trim();
    if device_id.is_empty() {
        return Err(forbidden(
            "invalid_device_caller: deviceAuthority.deviceId must not be empty",
        ));
    }
    if !auth.session_id.starts_with("dvs_") || auth.session_id.len() <= 4 {
        return Err(forbidden(
            "invalid_device_caller: deviceAuthority.sessionId must start with dvs_",
        ));
    }
    if evidence
        .session_id
        .as_deref()
        .is_some_and(|session_id| session_id != auth.session_id)
    {
        return Err(forbidden(
            "invalid_device_caller: sessionId does not match deviceAuthority.sessionId",
        ));
    }
    if evidence
        .runtime_id
        .as_deref()
        .is_some_and(|runtime_id| runtime_id != auth.session_id)
    {
        return Err(forbidden(
            "invalid_device_caller: runtimeId does not match deviceAuthority.sessionId",
        ));
    }
    let expected_principal = format!("device:{device_id}");
    if evidence
        .principal_id
        .as_deref()
        .is_some_and(|principal_id| principal_id != expected_principal)
    {
        return Err(forbidden(
            "invalid_device_caller: principalId does not match deviceAuthority.deviceId",
        ));
    }

    let policy = store
        .get_remote_device_policy()
        .await
        .map_err(|error| error.to_contract_error())?;
    if !policy.enabled {
        return Err(forbidden(
            "remote_access_disabled: remote access is disabled by policy",
        ));
    }
    if policy.policy_revision != auth.policy_revision {
        return Err(forbidden(format!(
            "policy_revision_mismatch: caller policyRevision {} != store {}",
            auth.policy_revision, policy.policy_revision
        )));
    }

    let device = store
        .get_remote_device(device_id)
        .await
        .map_err(|error| error.to_contract_error())?
        .ok_or_else(|| {
            forbidden(format!(
                "device_revoked: remote device '{device_id}' is not registered"
            ))
        })?;
    if device.status != "active" {
        return Err(forbidden(format!(
            "device_revoked: remote device '{device_id}' status is '{}'",
            device.status
        )));
    }
    if device.key_epoch != auth.key_epoch {
        return Err(forbidden(format!(
            "key_epoch_mismatch: caller keyEpoch {} != store {}",
            auth.key_epoch, device.key_epoch
        )));
    }
    if device.grant_revision != auth.grant_revision {
        return Err(forbidden(format!(
            "grant_revision_mismatch: caller grantRevision {} != store {}",
            auth.grant_revision, device.grant_revision
        )));
    }

    if !device.resources.project_ids.is_empty()
        && !device
            .resources
            .project_ids
            .iter()
            .any(|project_id| project_id == &evidence.project)
    {
        return Err(forbidden(format!(
            "resource_not_granted: project '{}' is not granted to device '{device_id}'",
            evidence.project
        )));
    }

    authorize_operation(store, &evidence.project, &device, kind_or_method, params, now_ms).await?;

    let display_name = evidence
        .name
        .as_deref()
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map(ToString::to_string)
        .unwrap_or_else(|| {
            let label = device.label.trim();
            if label.is_empty() {
                device_id.to_string()
            } else {
                label.to_string()
            }
        });
    let caller = Caller {
        agent_id: None,
        session: SessionId(auth.session_id.clone()),
        name: display_name,
        project: evidence.project.clone(),
        tier: Tier::Agent,
        locality: Locality::External,
        access: Some("device".into()),
        principal_id: Some(expected_principal),
    };

    Ok(VerifiedDeviceAuthority {
        caller,
        device,
        policy,
        authority: auth.clone(),
    })
}

async fn authorize_operation(
    store: &Store,
    project: &str,
    device: &RemoteDeviceRow,
    kind_or_method: &str,
    params: &Value,
    now_ms: i64,
) -> Result<(), ContractError> {
    match kind_or_method {
        "harness.prompt" | "harness.steer" | "prompt" | "steer" => Err(forbidden(
            "direct_harness_input_forbidden: direct harness prompt/steer is forbidden for remote devices",
        )),
        "message.post.send" => authorize_message_post_send(store, project, device, params).await,
        "harness.interrupt" | "runtime.stop" | "harness.remove" => {
            check_operate_grant(device, Some("stop"), now_ms)?;
            let agent_id = resolve_target_agent_id(store, project, params).await?;
            check_agent_allowed(&device.resources, &agent_id)
        }
        "harness.revive" | "runtime.resume" => {
            check_operate_grant(device, Some("resume"), now_ms)?;
            let agent_id = resolve_target_agent_id(store, project, params).await?;
            check_agent_allowed(&device.resources, &agent_id)
        }
        "harness.launch" | "runtime.launch" => {
            check_operate_grant(device, Some("launch"), now_ms)?;
            let agent_id = resolve_target_agent_id(store, project, params).await?;
            check_agent_allowed(&device.resources, &agent_id)
        }
        "local.sessionQueue.mutate" => {
            let req_params = params.get("request").unwrap_or(params);
            let action = req_params
                .get("action")
                .and_then(Value::as_str)
                .map(|value| value.trim().to_ascii_lowercase())
                .unwrap_or_default();
            if action != "cancel" {
                return Err(forbidden(
                    "operate_action_not_granted: remote device queue mutation only permits 'cancel'",
                ));
            }
            check_operate_grant(device, Some("stop"), now_ms)?;
            let agent_id = resolve_target_agent_id(store, project, req_params).await?;
            check_agent_allowed(&device.resources, &agent_id)
        }
        "agent.acp.call" => {
            let acp_method = params
                .get("method")
                .and_then(Value::as_str)
                .map(str::trim)
                .unwrap_or("");
            let lower = acp_method.to_ascii_lowercase();
            if lower.contains("respond")
                || lower.contains("permission")
                || lower.contains("approve")
                || lower.contains("approval")
                || lower.contains("elicitation")
            {
                return Err(forbidden(
                    "remote_permission_approval_disabled: remote permission/elicitation approval is forbidden",
                ));
            }
            if acp_method == "session/cancel" {
                check_operate_grant(device, Some("stop"), now_ms)?;
            } else if matches!(
                acp_method,
                "session/set_config_option"
                    | "session/set_mode"
                    | "session/set_model"
                    | nexus_contracts::headed_models::QUEUE_MODEL_SWITCH
            ) {
                check_operate_grant(device, None, now_ms)?;
            } else {
                return Err(forbidden(format!(
                    "device_command_not_allowed: ACP method '{acp_method}' is not allowed for remote devices"
                )));
            }
            let agent_id = resolve_target_agent_id(store, project, params).await?;
            check_agent_allowed(&device.resources, &agent_id)
        }
        "local.sessionQueue.read" => {
            if !has_scope(device, "read") {
                return Err(forbidden("scope_not_granted: device lacks 'read' scope"));
            }
            if params.get("eventsAfter").is_some() {
                return Err(forbidden(
                    "resource_not_granted: global queue stream read is forbidden for remote devices",
                ));
            }
            let agent_id = resolve_target_agent_id(store, project, params).await?;
            check_agent_allowed(&device.resources, &agent_id)
        }
        "agent.acp.state" => {
            if !has_scope(device, "read") {
                return Err(forbidden("scope_not_granted: device lacks 'read' scope"));
            }
            let agent_id = resolve_target_agent_id(store, project, params).await?;
            check_agent_allowed(&device.resources, &agent_id)
        }
        other => Err(forbidden(format!(
            "device_command_not_allowed: '{other}' is not permitted for remote devices"
        ))),
    }
}

async fn authorize_message_post_send(
    store: &Store,
    project: &str,
    device: &RemoteDeviceRow,
    params: &Value,
) -> Result<(), ContractError> {
    if !has_scope(device, "message") {
        return Err(forbidden(
            "scope_not_granted: device lacks 'message' scope",
        ));
    }

    if let Some(to) = params.get("to").and_then(Value::as_object) {
        let verb = to.get("verb").and_then(Value::as_str).unwrap_or("");
        match verb {
            "dm" => {
                let explicit_agent_id = non_empty_str(to.get("agentId"))
                    .or_else(|| non_empty_str(params.get("agentId")));
                let name = non_empty_str(to.get("name"))
                    .or_else(|| non_empty_str(params.get("recipient")));
                let agent_id =
                    resolve_dm_agent_id(store, project, explicit_agent_id, name).await?;
                return check_agent_allowed(&device.resources, &agent_id);
            }
            "post" => {
                let thread_id = non_empty_str(to.get("threadId"))
                    .or_else(|| non_empty_str(params.get("threadId")))
                    .or_else(|| non_empty_str(params.get("expectedThreadId")));
                let thread_name = non_empty_str(to.get("thread"))
                    .or_else(|| non_empty_str(params.get("thread")));
                let resolved_thread_id =
                    resolve_thread_id(store, thread_id, thread_name).await?;
                return check_thread_allowed(&device.resources, &resolved_thread_id);
            }
            "" => {
                if to.contains_key("thread") || to.contains_key("threadId") {
                    let thread_id = non_empty_str(to.get("threadId"))
                        .or_else(|| non_empty_str(params.get("threadId")))
                        .or_else(|| non_empty_str(params.get("expectedThreadId")));
                    let thread_name = non_empty_str(to.get("thread"))
                        .or_else(|| non_empty_str(params.get("thread")));
                    let resolved_thread_id =
                        resolve_thread_id(store, thread_id, thread_name).await?;
                    return check_thread_allowed(&device.resources, &resolved_thread_id);
                }
                if to.contains_key("agentId") || to.contains_key("name") {
                    let explicit_agent_id = non_empty_str(to.get("agentId"))
                        .or_else(|| non_empty_str(params.get("agentId")));
                    let name = non_empty_str(to.get("name"))
                        .or_else(|| non_empty_str(params.get("recipient")));
                    let agent_id =
                        resolve_dm_agent_id(store, project, explicit_agent_id, name).await?;
                    return check_agent_allowed(&device.resources, &agent_id);
                }
                return Err(forbidden(
                    "device_command_not_allowed: message target is missing or unsupported",
                ));
            }
            _ => {
                return Err(forbidden(
                    "device_command_not_allowed: remote devices may only send DMs or thread posts",
                ));
            }
        }
    }

    if let Some(thread_id) = non_empty_str(params.get("threadId"))
        .or_else(|| non_empty_str(params.get("expectedThreadId")))
    {
        let thread_name = non_empty_str(params.get("thread"));
        let resolved_thread_id =
            resolve_thread_id(store, Some(thread_id), thread_name).await?;
        return check_thread_allowed(&device.resources, &resolved_thread_id);
    }
    if let Some(thread_name) = non_empty_str(params.get("thread")) {
        let resolved_thread_id = resolve_thread_id(store, None, Some(thread_name)).await?;
        return check_thread_allowed(&device.resources, &resolved_thread_id);
    }

    let explicit_agent_id = non_empty_str(params.get("agentId"));
    let recipient_name =
        non_empty_str(params.get("recipient")).or_else(|| non_empty_str(params.get("to")));
    let agent_id =
        resolve_dm_agent_id(store, project, explicit_agent_id, recipient_name).await?;
    check_agent_allowed(&device.resources, &agent_id)
}

async fn resolve_dm_agent_id(
    store: &Store,
    project: &str,
    explicit_agent_id: Option<&str>,
    name: Option<&str>,
) -> Result<String, ContractError> {
    if let Some(agent_id) = explicit_agent_id {
        return Ok(agent_id.to_string());
    }
    let Some(name) = name else {
        return Err(forbidden(
            "resource_not_granted: DM target requires agentId or name",
        ));
    };
    if let Some(agent) = Agents::new(store)
        .find_by_project_name(project, name)
        .await
        .map_err(|error| error.to_contract_error())?
    {
        return Ok(agent.agent_id);
    }
    if let Some(session) = Sessions::new(store)
        .find_by_name(project, name)
        .await
        .map_err(|error| error.to_contract_error())?
    {
        if let Some(agent_id) = session.agent_id {
            return Ok(agent_id);
        }
    }
    Err(forbidden(format!(
        "resource_not_granted: target agent '{name}' could not be resolved"
    )))
}

async fn resolve_thread_id(
    store: &Store,
    explicit_thread_id: Option<&str>,
    thread_name: Option<&str>,
) -> Result<String, ContractError> {
    let threads = Threads::new(store);
    if let (Some(tid), Some(name)) = (explicit_thread_id, thread_name) {
        if let Ok(row) = threads.find_active_checked(name, Some(tid)).await {
            return Ok(row.thread_id.0);
        }
        return Err(forbidden(format!(
            "resource_not_granted: thread '{name}' ({tid}) could not be verified"
        )));
    }
    if let Some(tid) = explicit_thread_id {
        if let Some(row) = threads
            .find_active_by_id(&nexus_contracts::ids::ThreadId(tid.to_string()))
            .await
            .map_err(|error| error.to_contract_error())?
        {
            return Ok(row.thread_id.0);
        }
        return Ok(tid.to_string());
    }
    let Some(name) = thread_name else {
        return Err(forbidden(
            "resource_not_granted: thread post target requires thread or threadId",
        ));
    };
    if let Some(row) = threads
        .find_active_any_by_name(name)
        .await
        .map_err(|error| error.to_contract_error())?
    {
        return Ok(row.thread_id.0);
    }
    if let Some(row) = RoutingThreads::new(store)
        .list_active()
        .await
        .map_err(|error| error.to_contract_error())?
        .into_iter()
        .find(|t| t.name == name)
    {
        return Ok(row.thread_id.0);
    }
    Err(forbidden(format!(
        "resource_not_granted: thread '{name}' could not be resolved"
    )))
}

async fn resolve_target_agent_id(
    store: &Store,
    project: &str,
    params: &Value,
) -> Result<String, ContractError> {
    if let Some(agent_id) = non_empty_str(params.get("agentId")) {
        return Ok(agent_id.to_string());
    }
    if let Some(name) = non_empty_str(params.get("name")) {
        if let Some(agent) = Agents::new(store)
            .find_by_project_name(project, name)
            .await
            .map_err(|error| error.to_contract_error())?
        {
            return Ok(agent.agent_id);
        }
        if let Some(session) = Sessions::new(store)
            .find_by_name(project, name)
            .await
            .map_err(|error| error.to_contract_error())?
        {
            if let Some(agent_id) = session.agent_id {
                return Ok(agent_id);
            }
        }
    }
    for key in ["expectedSessionId", "sessionId", "expectedRuntimeId", "runtimeId"] {
        if let Some(session_id) = non_empty_str(params.get(key)) {
            if let Some(session) = Sessions::new(store)
                .find_by_session_id(&SessionId(session_id.to_string()))
                .await
                .map_err(|error| error.to_contract_error())?
            {
                if let Some(agent_id) = session.agent_id {
                    return Ok(agent_id);
                }
            }
            if let Some(runtime) = AgentRuntimes::new(store)
                .find_by_runtime_id(session_id)
                .await
                .map_err(|error| error.to_contract_error())?
            {
                return Ok(runtime.agent_id);
            }
        }
    }
    Err(forbidden(
        "resource_not_granted: target agentId could not be resolved",
    ))
}

fn has_scope(device: &RemoteDeviceRow, scope: &str) -> bool {
    device.scopes.iter().any(|entry| entry == scope)
}

fn check_agent_allowed(
    resources: &RemoteDeviceResources,
    agent_id: &str,
) -> Result<(), ContractError> {
    if resources.deny_agent_ids.iter().any(|id| id == agent_id) {
        return Err(forbidden(format!(
            "resource_not_granted: agent '{agent_id}' is explicitly denied"
        )));
    }
    if !resources.agent_ids.iter().any(|id| id == agent_id) {
        return Err(forbidden(format!(
            "resource_not_granted: agent '{agent_id}' is not granted to device"
        )));
    }
    Ok(())
}

fn check_thread_allowed(
    resources: &RemoteDeviceResources,
    thread_id: &str,
) -> Result<(), ContractError> {
    if resources.deny_thread_ids.iter().any(|id| id == thread_id) {
        return Err(forbidden(format!(
            "resource_not_granted: thread '{thread_id}' is explicitly denied"
        )));
    }
    if !resources.thread_ids.iter().any(|id| id == thread_id) {
        return Err(forbidden(format!(
            "resource_not_granted: thread '{thread_id}' is not granted to device"
        )));
    }
    Ok(())
}

fn check_operate_grant(
    device: &RemoteDeviceRow,
    required_action: Option<&str>,
    now_ms: i64,
) -> Result<(), ContractError> {
    if !has_scope(device, "operate") {
        return Err(forbidden(
            "scope_not_granted: device lacks 'operate' scope",
        ));
    }
    let Some(expires_at) = device.operate_expires_at else {
        return Err(forbidden(
            "operate_expired: device operate grant requires bounded operateExpiresAt",
        ));
    };
    if now_ms > expires_at {
        return Err(forbidden(
            "operate_expired: device operate grant has expired",
        ));
    }
    match required_action {
        Some(action) => {
            if !device
                .resources
                .operate_actions
                .iter()
                .any(|granted| granted == action)
            {
                return Err(forbidden(format!(
                    "operate_action_not_granted: device lacks '{action}' operate action"
                )));
            }
        }
        None => {
            if device.resources.operate_actions.is_empty() {
                return Err(forbidden(
                    "operate_action_not_granted: device has no granted operate actions",
                ));
            }
        }
    }
    Ok(())
}

/// Re-verify live policy + device status/grant for a previously constructed device [`Caller`]
/// (used by nested defense-in-depth checks such as ACP session authorization / revive).
pub(crate) async fn recheck_verified_device_caller(
    store: &Store,
    caller: &Caller,
    agent_id: &str,
    required_scope: &str,
    required_action: Option<&str>,
    now_ms: i64,
) -> Result<(), ContractError> {
    if !is_verified_device_caller(caller) {
        return Err(forbidden("invalid_device_caller: not a verified device caller"));
    }
    let device_id = caller
        .principal_id
        .as_deref()
        .and_then(|p| p.strip_prefix("device:"))
        .ok_or_else(|| forbidden("invalid_device_caller: missing device principal"))?;
    let policy = store
        .get_remote_device_policy()
        .await
        .map_err(|error| error.to_contract_error())?;
    if !policy.enabled {
        return Err(forbidden(
            "remote_access_disabled: remote access is disabled by policy",
        ));
    }
    let device = store
        .get_remote_device(device_id)
        .await
        .map_err(|error| error.to_contract_error())?
        .ok_or_else(|| forbidden("device_revoked: remote device is not registered"))?;
    if device.status != "active" {
        return Err(forbidden("device_revoked: remote device is not active"));
    }
    if required_scope == "operate" {
        check_operate_grant(&device, required_action, now_ms)?;
    } else if !has_scope(&device, required_scope) {
        return Err(forbidden(format!(
            "scope_not_granted: device lacks '{required_scope}' scope"
        )));
    }
    check_agent_allowed(&device.resources, agent_id)
}

fn non_empty_str(value: Option<&Value>) -> Option<&str> {
    value
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

fn forbidden(message: impl Into<String>) -> ContractError {
    ContractError {
        code: codes::FORBIDDEN,
        message: message.into(),
    }
}
