//! Read-only projection of existing Nexus admin groups for local peer visibility selection.
use super::*;
use nexus_store::repos::AgentGroups;

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ResolveGroup {
    group: String,
}

pub(super) async fn handle_query(
    state: &AppState,
    request_id: String,
    caller: Option<DaemonIpcCaller>,
    params: Value,
) -> DaemonIpcResponse {
    if !caller.as_ref().is_some_and(|caller| {
        (is_local_operator(caller)
            && caller.locality == Locality::Local
            && caller.agent_id.is_none())
            || is_gateway_service(caller)
    }) {
        return failure(
            request_id,
            codes::UNAUTHORIZED,
            "peer visibility group reads require local operator authority",
        );
    }
    let request = match serde_json::from_value::<ResolveGroup>(params) {
        Ok(request)
            if !request.group.trim().is_empty()
                && request.group.len() <= 128
                && !request.group.chars().any(char::is_control) =>
        {
            request
        }
        _ => {
            return failure(
                request_id,
                codes::INVALID_PARAMS,
                "group must be non-empty and at most 128 bytes",
            )
        }
    };
    // Admin group assignments own this transport writer gate. Do not acquire the split identity
    // gate: groups live in transport, and this projection needs no agent-name/identity lookup.
    let _fence = state.store.write_lock().lock_owned().await;
    match read_group(state, &request.group).await {
        Ok(result) => DaemonIpcResponse::success(request_id, result),
        Err(error) => store_failure(request_id, error),
    }
}

async fn read_group(state: &AppState, group: &str) -> Result<Value, ContractError> {
    let exists = AgentGroups::new(&state.store)
        .exists_any_project(group)
        .await
        .map_err(|error| error.to_contract_error())?;
    if !exists {
        return Ok(json!({"exists":false,"agentIds":[]}));
    }
    // Same across-project exact-name and deduplication semantics as members_any_project, but
    // bound the cursor and exclude mutable names. Corrupt oversized IDs never hydrate a payload.
    let mut rows = state.store.conn.query(
        "SELECT CASE WHEN length(CAST(agent_id AS BLOB)) <= 128 THEN agent_id END
         FROM agent_group_members WHERE group_name=?1 GROUP BY agent_id ORDER BY agent_id LIMIT 513",
        [group],
    ).await.map_err(|_| ContractError { code: codes::INTERNAL_ERROR, message: "group membership unavailable".into() })?;
    let mut agent_ids = Vec::new();
    while let Some(row) = rows.next().await.map_err(|_| ContractError {
        code: codes::INTERNAL_ERROR,
        message: "group membership unavailable".into(),
    })? {
        if agent_ids.len() == 512 {
            return Err(ContractError {
                code: codes::INVALID_PARAMS,
                message: "group exceeds 512 members".into(),
            });
        }
        let id: Option<String> = row.get(0).map_err(|_| ContractError {
            code: codes::INTERNAL_ERROR,
            message: "invalid group member identity".into(),
        })?;
        let id = id
            .filter(|id| !id.is_empty() && !id.chars().any(|c| c.is_control() || c.is_whitespace()))
            .ok_or_else(|| ContractError {
                code: codes::INTERNAL_ERROR,
                message: "invalid group member identity".into(),
            })?;
        agent_ids.push(id);
    }
    Ok(json!({"exists":true,"agentIds":agent_ids}))
}
