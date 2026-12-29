//! Session background-task operations (`_nexus/session/background_task`,
//! `_nexus/session/background_tasks/list`, `_nexus/session/background_tasks/foreground`,
//! `_nexus/session/background_tasks/stop`) and per-harness capability projection (T-1698).
//!
//! Invariant: Harnesses without native support fail closed. Capabilities declare `false` with an
//! explicit reason, unsupported methods are omitted from `methods[]`, and direct calls return
//! `METHOD_NOT_FOUND` rather than faking backgrounding or stopping.

use nexus_contracts::background_ops::{
    BackgroundTaskActionParams, BackgroundTaskCapabilities, BackgroundTaskParams,
    BackgroundTasksListParams, BackgroundTasksListResult, NEXUS_SESSION_BACKGROUND_TASK,
    NEXUS_SESSION_BACKGROUND_TASKS_FOREGROUND, NEXUS_SESSION_BACKGROUND_TASKS_LIST,
    NEXUS_SESSION_BACKGROUND_TASKS_STOP,
};
use nexus_contracts::{codes, ContractError, RpcError, SessionId};
use nexus_store::repos::AgentRuntimes;
use serde_json::{json, Value};

use crate::daemon::AppState;

use super::session_history::resolve_harness_and_mode;

fn rpc_err(code: i32, message: impl Into<String>) -> RpcError {
    RpcError::from(ContractError {
        code,
        message: message.into(),
    })
}

/// Returns true if `method` is a T-1698 session background-task method.
pub fn is_background_method(method: &str) -> bool {
    matches!(
        method,
        NEXUS_SESSION_BACKGROUND_TASK
            | NEXUS_SESSION_BACKGROUND_TASKS_LIST
            | NEXUS_SESSION_BACKGROUND_TASKS_FOREGROUND
            | NEXUS_SESSION_BACKGROUND_TASKS_STOP
    )
}

/// Returns true if `method` is a read-only background-task query (no write authority required).
pub fn is_read_only_background_method(method: &str) -> bool {
    method == NEXUS_SESSION_BACKGROUND_TASKS_LIST
}

/// Enrich an `agent.acp.state` payload with `backgroundCapabilities` and advertised methods.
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
    let caps = BackgroundTaskCapabilities::for_harness(&harness, headed);
    payload["backgroundCapabilities"] = serde_json::to_value(&caps).unwrap_or(Value::Null);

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
}

/// Execute a T-1698 background-task ACP call against an exact bound session.
pub async fn execute_background_call(
    state: &AppState,
    agent_id: &str,
    session_id: &SessionId,
    method: &str,
    params: Value,
) -> Result<Value, RpcError> {
    let current_state = state.agent.acp_state(session_id).await.ok();
    let (harness, headed, _) =
        resolve_harness_and_mode(state, agent_id, session_id, current_state.as_ref())
            .await
            .map_err(RpcError::from)?;
    let caps = BackgroundTaskCapabilities::for_harness(&harness, headed);

    match method {
        NEXUS_SESSION_BACKGROUND_TASK => {
            let _req: BackgroundTaskParams = serde_json::from_value(params.clone())
                .map_err(|e| rpc_err(codes::INVALID_PARAMS, format!("invalid params: {e}")))?;
            if !caps.can_background {
                return Err(rpc_err(
                    codes::METHOD_NOT_FOUND,
                    caps.background_reason.unwrap_or_else(|| {
                        "this harness does not support backgrounding active tasks".to_string()
                    }),
                ));
            }
            state
                .agent
                .acp_call(session_id, NEXUS_SESSION_BACKGROUND_TASK, params)
                .await
        }
        NEXUS_SESSION_BACKGROUND_TASKS_LIST => {
            let _req: BackgroundTasksListParams = serde_json::from_value(params)
                .map_err(|e| rpc_err(codes::INVALID_PARAMS, format!("invalid params: {e}")))?;
            if !caps.can_list {
                return Err(rpc_err(
                    codes::METHOD_NOT_FOUND,
                    "this harness does not support listing background tasks",
                ));
            }
            let runtime_roots = AgentRuntimes::new(&state.store)
                .list_active_runtime_pids()
                .await
                .unwrap_or_default();
            let registry = state.subagents.clone();
            let rid = session_id.0.clone();
            let tasks = tokio::task::spawn_blocking(move || {
                registry.snapshot_for_runtime(&rid, &runtime_roots)
            })
            .await
            .unwrap_or_default();
            let result = BackgroundTasksListResult {
                tasks,
                capabilities: caps,
            };
            serde_json::to_value(result)
                .map_err(|e| rpc_err(codes::INTERNAL_ERROR, format!("serialize failed: {e}")))
        }
        NEXUS_SESSION_BACKGROUND_TASKS_FOREGROUND => {
            let req: BackgroundTaskActionParams = serde_json::from_value(params.clone())
                .map_err(|e| rpc_err(codes::INVALID_PARAMS, format!("invalid params: {e}")))?;
            if req.task_id.trim().is_empty() {
                return Err(rpc_err(
                    codes::INVALID_PARAMS,
                    "taskId must be a non-empty string",
                ));
            }
            if !caps.can_foreground {
                return Err(rpc_err(
                    codes::METHOD_NOT_FOUND,
                    caps.foreground_reason.unwrap_or_else(|| {
                        "this harness does not support foregrounding background tasks".to_string()
                    }),
                ));
            }
            state
                .agent
                .acp_call(
                    session_id,
                    NEXUS_SESSION_BACKGROUND_TASKS_FOREGROUND,
                    params,
                )
                .await
        }
        NEXUS_SESSION_BACKGROUND_TASKS_STOP => {
            let req: BackgroundTaskActionParams = serde_json::from_value(params.clone())
                .map_err(|e| rpc_err(codes::INVALID_PARAMS, format!("invalid params: {e}")))?;
            if req.task_id.trim().is_empty() {
                return Err(rpc_err(
                    codes::INVALID_PARAMS,
                    "taskId must be a non-empty string",
                ));
            }
            if !caps.can_stop {
                return Err(rpc_err(
                    codes::METHOD_NOT_FOUND,
                    caps.stop_reason.unwrap_or_else(|| {
                        "this harness does not support stopping individual background tasks"
                            .to_string()
                    }),
                ));
            }
            state
                .agent
                .acp_call(session_id, NEXUS_SESSION_BACKGROUND_TASKS_STOP, params)
                .await
        }
        _ => Err(rpc_err(
            codes::METHOD_NOT_FOUND,
            "unknown background task method",
        )),
    }
}
