//! Session history operations (`session/fork`, `_nexus/session/fork`, `_nexus/session/rewind`)
//! and per-harness capability projection (T-529).
//!
//! Invariant: Fork and rewind NEVER delete or mutate the original session's durable row or
//! native transcript. Rewind always forks (except headed `agy`, which drives `/rewind` in place
//! through the isolated `ScreenRewindDriver` while recording a pre-rewind snapshot in metadata).

use std::path::PathBuf;
use std::time::Duration;

use nexus_contracts::history_ops::{
    HistoryCapabilities, SessionForkParams, SessionHistoryResult, SessionRewindParams,
    NEXUS_SESSION_FORK, NEXUS_SESSION_REWIND, SESSION_FORK,
};
use nexus_contracts::{codes, Caller, ContractError, RpcError, SessionId};
use nexus_store::repos::{
    AgentOwner, AgentRuntimes, Agents, Metadata, MetadataEntity, NewAgent, NewAgentRuntime,
    NewSession, Sessions,
};
use serde_json::{json, Value};
use uuid::Uuid;

use crate::daemon::AppState;

fn contract_err(code: i32, message: impl Into<String>) -> ContractError {
    ContractError {
        code,
        message: message.into(),
    }
}

fn rpc_err(code: i32, message: impl Into<String>) -> RpcError {
    RpcError::from(contract_err(code, message))
}

/// Returns true if `method` is a T-529 session history method.
pub fn is_history_method(method: &str) -> bool {
    matches!(
        method,
        SESSION_FORK | NEXUS_SESSION_FORK | NEXUS_SESSION_REWIND
    )
}

/// Determine the harness id and headedness for an active bound session.
pub(crate) async fn resolve_harness_and_mode(
    state: &AppState,
    agent_id: &str,
    session_id: &SessionId,
    acp_state: Option<&Value>,
) -> Result<(String, bool, Option<String>), ContractError> {
    let active = AgentRuntimes::new(&state.store)
        .active_for_agent(agent_id)
        .await
        .map_err(|e| e.to_contract_error())?;
    let session_row = Sessions::new(&state.store)
        .find_by_session_id(session_id)
        .await
        .map_err(|e| e.to_contract_error())?;

    let harness = active
        .as_ref()
        .map(|r| r.harness.clone())
        .or_else(|| session_row.as_ref().and_then(|s| s.agent.clone()))
        .unwrap_or_else(|| "unknown".to_string());

    let transport = active
        .as_ref()
        .and_then(|r| r.transport.as_deref())
        .or_else(|| session_row.as_ref().and_then(|s| s.transport.as_deref()));

    let headed = match acp_state.and_then(|v| v.get("backend")).and_then(Value::as_str) {
        Some("headed") => true,
        Some("acp") => false,
        _ => matches!(transport, Some("pty") | Some("codex-appserver")),
    };

    let native_session_id = acp_state
        .and_then(|v| v.get("nativeSessionId"))
        .and_then(Value::as_str)
        .map(str::to_string)
        .or_else(|| {
            session_row
                .as_ref()
                .and_then(|s| s.harness_session_id.clone())
        });

    Ok((harness, headed, native_session_id))
}

/// Enrich an `agent.acp.state` payload with `historyCapabilities`, advertised methods, and
/// standard ACP `capabilities.session.fork` when supported.
pub async fn enrich_acp_state(
    state: &AppState,
    agent_id: &str,
    session_id: &SessionId,
    payload: &mut Value,
) {
    let Ok((harness, headed, _)) =
        resolve_harness_and_mode(state, agent_id, session_id, Some(payload)).await
    else {
        return;
    };
    let caps = HistoryCapabilities::for_harness(&harness, headed);
    payload["historyCapabilities"] = serde_json::to_value(&caps).unwrap_or(Value::Null);

    let advertised = caps.advertised_methods();
    if let Some(methods) = payload.get_mut("methods").and_then(Value::as_array_mut) {
        for m in &advertised {
            if !methods.iter().any(|v| v.as_str() == Some(*m)) {
                methods.push(Value::String((*m).to_string()));
            }
        }
    } else if !advertised.is_empty() {
        payload["methods"] = json!(advertised);
    }

    if caps.can_fork {
        if let Some(init) = payload.get_mut("initialize").and_then(Value::as_object_mut) {
            let agent_caps = init
                .entry("agentCapabilities")
                .or_insert_with(|| json!({}));
            if let Some(ac_obj) = agent_caps.as_object_mut() {
                let sess = ac_obj.entry("session").or_insert_with(|| json!({}));
                if let Some(sess_obj) = sess.as_object_mut() {
                    sess_obj.entry("fork").or_insert_with(|| json!({}));
                }
            }
        }
    }
}

fn claude_projects_dir() -> Option<PathBuf> {
    if let Ok(custom) = std::env::var("CLAUDE_CONFIG_DIR") {
        let trimmed = custom.trim();
        if !trimmed.is_empty() {
            return Some(PathBuf::from(trimmed).join("projects"));
        }
    }
    std::env::var("HOME")
        .ok()
        .filter(|h| !h.trim().is_empty())
        .map(|h| PathBuf::from(h).join(".claude").join("projects"))
}

/// Execute harness-native fork when native artifacts or server endpoints are present.
///
/// Fails closed if the native harness cannot perform the fork: Nexus never fabricates a
/// nonexistent native session/thread ID or creates an unresumable orphan session.
#[allow(clippy::too_many_arguments)]
async fn try_native_fork(
    state: &AppState,
    session_id: &SessionId,
    harness: &str,
    native_session_id: Option<&str>,
    native_message_id: Option<&str>,
    native_turn_id: Option<&str>,
    message_ordinal: Option<u64>,
    mode: Option<&str>,
    raw_params: &Value,
) -> Result<String, RpcError> {
    let normalized = harness.trim().to_ascii_lowercase();
    let exclude_target = mode == Some("before");
    match normalized.as_str() {
        "claude" | "claude-code" => {
            if let (Some(orig_native), Some(projects_dir)) =
                (native_session_id, claude_projects_dir())
            {
                if nexus_harness_claude::native::fork::find_claude_session_jsonl(
                    &projects_dir,
                    orig_native,
                )
                .is_some()
                {
                    let orig = orig_native.to_string();
                    let target = native_message_id.map(str::to_string);
                    let outcome = tokio::task::spawn_blocking(move || {
                        nexus_harness_claude::native::fork::fork_claude_session_jsonl_with_options(
                            &projects_dir,
                            &orig,
                            target.as_deref(),
                            message_ordinal,
                            exclude_target,
                        )
                    })
                    .await
                    .map_err(|e| rpc_err(codes::INTERNAL_ERROR, format!("fork task failed: {e}")))?
                    .map_err(|e| rpc_err(codes::INVALID_PARAMS, e.to_string()))?;
                    return Ok(outcome.forked_session_id);
                }
            }
            // Fall back to live ACP pass-through (`session/fork`), failing closed if unsupported.
            let resp = state
                .agent
                .acp_call(session_id, SESSION_FORK, raw_params.clone())
                .await
                .map_err(|err| {
                    rpc_err(
                        err.code,
                        format!(
                            "Claude native fork failed (JSONL not found and ACP session/fork refused: {})",
                            err.message
                        ),
                    )
                })?;
            resp.get("sessionId")
                .and_then(Value::as_str)
                .filter(|id| !id.trim().is_empty())
                .map(str::to_string)
                .ok_or_else(|| {
                    rpc_err(
                        codes::INTERNAL_ERROR,
                        "Claude ACP session/fork response missing sessionId",
                    )
                })
        }
        "codex" => {
            // Route through `acp_call` (`RoutingTurnExec` dispatches bound Codex app-server
            // sessions to `CodexAppServerClient::thread_fork`; headless ACP adapters handle
            // `session/fork` directly). Fail closed on any transport or protocol error.
            let mut fork_params = raw_params.clone();
            if let (Some(obj), Some(turn_id)) = (fork_params.as_object_mut(), native_turn_id) {
                obj.insert("lastTurnId".to_string(), Value::String(turn_id.to_string()));
            }
            let resp = state
                .agent
                .acp_call(session_id, SESSION_FORK, fork_params)
                .await
                .map_err(|err| {
                    rpc_err(
                        err.code,
                        format!("Codex native fork failed: {}", err.message),
                    )
                })?;
            resp.get("sessionId")
                .or_else(|| resp.get("threadId"))
                .and_then(Value::as_str)
                .filter(|id| !id.trim().is_empty())
                .map(str::to_string)
                .ok_or_else(|| {
                    rpc_err(
                        codes::INTERNAL_ERROR,
                        "Codex native fork response missing sessionId/threadId",
                    )
                })
        }
        "opencode" => {
            if let (Some(orig_native), Ok(base_url)) = (
                native_session_id,
                std::env::var("NEXUS_OPENCODE_SERVER_URL"),
            ) {
                if !base_url.trim().is_empty() {
                    let orig = orig_native.to_string();
                    let target = native_message_id.map(str::to_string);
                    let outcome = tokio::task::spawn_blocking(move || {
                        nexus_harness_opencode::fork::fork_opencode_session(
                            &base_url,
                            &orig,
                            target.as_deref(),
                            Duration::from_secs(15),
                        )
                    })
                    .await
                    .map_err(|e| rpc_err(codes::INTERNAL_ERROR, format!("fork task failed: {e}")))?
                    .map_err(|e| rpc_err(codes::INTERNAL_ERROR, e.to_string()))?;
                    return Ok(outcome.forked_session_id);
                }
            }
            let resp = state
                .agent
                .acp_call(session_id, SESSION_FORK, raw_params.clone())
                .await
                .map_err(|err| {
                    rpc_err(
                        err.code,
                        format!("OpenCode native fork failed: {}", err.message),
                    )
                })?;
            resp.get("sessionId")
                .and_then(Value::as_str)
                .filter(|id| !id.trim().is_empty())
                .map(str::to_string)
                .ok_or_else(|| {
                    rpc_err(
                        codes::INTERNAL_ERROR,
                        "OpenCode native fork response missing sessionId",
                    )
                })
        }
        other => Err(rpc_err(
            codes::METHOD_NOT_FOUND,
            format!("Native fork is not supported for harness '{other}'"),
        )),
    }
}

/// Execute `session/fork`, `_nexus/session/fork`, or `_nexus/session/rewind`.
pub async fn execute_history_call(
    state: &AppState,
    _caller: &Caller,
    agent_id: &str,
    session_id: &SessionId,
    method: &str,
    params: Value,
) -> Result<Value, RpcError> {
    let is_rewind = method == NEXUS_SESSION_REWIND;
    let acp_state = state.agent.acp_state(session_id).await.ok();
    let (harness, headed, native_session_id) =
        resolve_harness_and_mode(state, agent_id, session_id, acp_state.as_ref())
            .await
            .map_err(RpcError::from)?;
    let caps = HistoryCapabilities::for_harness(&harness, headed);

    if !is_rewind && !caps.can_fork {
        return Err(rpc_err(
            codes::METHOD_NOT_FOUND,
            caps.fork_reason
                .unwrap_or_else(|| "Fork is not supported for this harness".to_string()),
        ));
    }
    if is_rewind && !caps.can_rewind {
        return Err(rpc_err(
            codes::METHOD_NOT_FOUND,
            caps.rewind_reason
                .unwrap_or_else(|| "Rewind is not supported for this harness".to_string()),
        ));
    }

    let (cwd_override, message_id, message_ordinal, native_message_id, native_turn_id, label, mode) =
        if is_rewind {
            let parsed: SessionRewindParams = serde_json::from_value(params.clone())
                .map_err(|e| rpc_err(codes::INVALID_PARAMS, format!("invalid rewind params: {e}")))?;
            (
                None,
                parsed.message_id,
                parsed.message_ordinal,
                parsed.native_message_id,
                parsed.native_turn_id,
                None,
                None,
            )
        } else {
            let parsed: SessionForkParams = serde_json::from_value(params.clone())
                .map_err(|e| rpc_err(codes::INVALID_PARAMS, format!("invalid fork params: {e}")))?;
            (
                parsed.cwd,
                parsed.message_id,
                parsed.message_ordinal,
                parsed.native_message_id,
                parsed.native_turn_id,
                parsed.label,
                parsed.mode,
            )
        };

    let agents = Agents::new(&state.store);
    let sessions = Sessions::new(&state.store);
    let runtimes = AgentRuntimes::new(&state.store);
    let metadata = Metadata::new(&state.store);

    let orig_agent = agents
        .find_by_id(agent_id)
        .await
        .map_err(|e| RpcError::from(e.to_contract_error()))?
        .ok_or_else(|| rpc_err(codes::NOT_FOUND, "unknown agent"))?;
    let orig_session = sessions
        .find_by_session_id(session_id)
        .await
        .map_err(|e| RpcError::from(e.to_contract_error()))?
        .ok_or_else(|| rpc_err(codes::NOT_FOUND, "public Nexus session does not exist"))?;
    let orig_runtime = runtimes
        .active_for_agent(agent_id)
        .await
        .map_err(|e| RpcError::from(e.to_contract_error()))?
        .ok_or_else(|| rpc_err(codes::NOT_FOUND, "agent has no active runtime"))?;

    let mut warnings = vec![
        "Files changed after this point stay as they are. Shell commands may have changed other files.".to_string(),
    ];

    // Headed agy rewind runs in place via the isolated ScreenRewindDriver while recording a
    // non-destructive snapshot in Nexus metadata. Fail closed if the driver cannot execute.
    if is_rewind && caps.rewind_in_place {
        let driver_resp = state
            .agent
            .acp_call(session_id, NEXUS_SESSION_REWIND, params.clone())
            .await?;
        let steps_moved = driver_resp.get("stepsMoved").and_then(Value::as_u64);
        warnings.push(
            "Antigravity rewinds in place; the earlier continuation stays viewable in Nexus history."
                .to_string(),
        );
        let rewind_record = json!({
            "lastRewind": {
                "kind": "rewind",
                "inPlace": true,
                "messageId": message_id,
                "messageOrdinal": message_ordinal,
                "nativeMessageId": native_message_id,
                "nativeTurnId": native_turn_id,
                "stepsMoved": steps_moved,
                "previousNativeSessionId": native_session_id,
                "recordedAt": nexus_common::now(),
            }
        });
        let _ = metadata
            .set(
                &orig_agent.project,
                MetadataEntity::Agent,
                agent_id,
                &rewind_record,
            )
            .await;

        let result = SessionHistoryResult {
            session_id: session_id.0.clone(),
            agent_id: agent_id.to_string(),
            agent_name: orig_agent
                .name
                .clone()
                .unwrap_or_else(|| orig_session.display_name()),
            parent_session_id: session_id.0.clone(),
            fork_kind: "rewind".to_string(),
            harness,
            original_preserved: true,
            in_place: true,
            native_session_id: native_session_id.clone(),
            previous_native_session_id: native_session_id,
            message_id,
            message_ordinal,
            warnings,
        };
        return serde_json::to_value(result)
            .map_err(|e| rpc_err(codes::INTERNAL_ERROR, e.to_string()));
    }

    // Non-destructive fork (used by BOTH `session/fork` AND `_nexus/session/rewind`).
    let forked_native_id = try_native_fork(
        state,
        session_id,
        &harness,
        native_session_id.as_deref(),
        native_message_id.as_deref(),
        native_turn_id.as_deref(),
        message_ordinal,
        mode.as_deref(),
        &params,
    )
    .await?;

    let short = &Uuid::new_v4().simple().to_string()[..6];
    let new_agent_id = format!("a_{}", Uuid::new_v4().simple());
    let new_session_id = SessionId(format!("s_{}", Uuid::new_v4().simple()));
    let base_name = orig_agent
        .name
        .clone()
        .unwrap_or_else(|| orig_session.display_name());
    let fork_kind = if is_rewind { "rewind" } else { "fork" };
    let new_name = label
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| format!("{base_name}-{fork_kind}-{short}"));
    let effective_cwd = cwd_override
        .filter(|s| !s.trim().is_empty())
        .or_else(|| orig_runtime.cwd.clone())
        .or_else(|| orig_session.cwd.clone());

    let owner = match (
        orig_agent.owner_name.clone(),
        orig_agent.owner_project.clone(),
    ) {
        (Some(name), Some(project)) => Some(AgentOwner {
            name,
            project,
            session_id: orig_agent.owner_session_id.clone(),
            agent_id: orig_agent.owner_agent_id.clone(),
        }),
        _ => None,
    };

    agents
        .create(NewAgent {
            agent_id: new_agent_id.clone(),
            project: orig_agent.project.clone(),
            name: Some(new_name.clone()),
            default_harness: orig_agent
                .default_harness
                .clone()
                .or_else(|| Some(harness.clone())),
            role: orig_agent.role.clone(),
            tier: Some(orig_agent.tier.clone()),
            owner,
        })
        .await
        .map_err(|e| RpcError::from(e.to_contract_error()))?;

    sessions
        .create(NewSession {
            session_id: new_session_id.clone(),
            name: Some(new_name.clone()),
            agent: Some(harness.clone()),
            kind: orig_session.kind.clone(),
            role: orig_session.role.clone(),
            tier: orig_session.tier.clone(),
            harness_session_id: Some(forked_native_id.clone()),
            client_key: None,
            cwd: effective_cwd.clone(),
            project: orig_session.project.clone(),
            transport: orig_session.transport.clone(),
        })
        .await
        .map_err(|e| RpcError::from(e.to_contract_error()))?;

    sessions
        .set_agent_id(&new_session_id, &new_agent_id)
        .await
        .map_err(|e| RpcError::from(e.to_contract_error()))?;

    runtimes
        .create(NewAgentRuntime {
            runtime_id: new_session_id.0.clone(),
            agent_id: new_agent_id.clone(),
            harness: harness.clone(),
            cwd: effective_cwd,
            transport: orig_runtime.transport.clone(),
            presence: Some("offline".to_string()),
            active: true,
        })
        .await
        .map_err(|e| RpcError::from(e.to_contract_error()))?;

    // Record fork lineage metadata on the new agent without mutating the original.
    let fork_meta = json!({
        "forkRef": {
            "parentSessionId": session_id.0,
            "parentAgentId": agent_id,
            "forkKind": fork_kind,
            "messageId": message_id,
            "messageOrdinal": message_ordinal,
            "nativeMessageId": native_message_id,
            "nativeTurnId": native_turn_id,
            "nativeSessionId": forked_native_id,
            "previousNativeSessionId": native_session_id,
            "createdAt": nexus_common::now(),
        }
    });
    let _ = metadata
        .set(
            &orig_agent.project,
            MetadataEntity::Agent,
            &new_agent_id,
            &fork_meta,
        )
        .await;

    let result = SessionHistoryResult {
        session_id: new_session_id.0,
        agent_id: new_agent_id,
        agent_name: new_name,
        parent_session_id: session_id.0.clone(),
        fork_kind: fork_kind.to_string(),
        harness,
        original_preserved: true,
        in_place: false,
        native_session_id: Some(forked_native_id),
        previous_native_session_id: native_session_id,
        message_id,
        message_ordinal,
        warnings,
    };

    serde_json::to_value(result).map_err(|e| rpc_err(codes::INTERNAL_ERROR, e.to_string()))
}
