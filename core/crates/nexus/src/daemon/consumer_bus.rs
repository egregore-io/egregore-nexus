//! The Gateway terminates a node hop. Only the destination resolves a consumer.
//! Stable agent addresses use the existing policy-checked harness adapter.
use super::{app::AppState, daemon_ipc::GATEWAY_SERVICE_SESSION_ID, device_authority, routing};
use crate::error::{contract_to_rpc, invalid_params, nexus_error_to_rpc, unauthorized};
use nexus_common::{now, NexusError};
use nexus_contracts::{
    AgentId, Caller, DeliveryTiming, Kind, Message, MessageId, ProjectId, Provenance, RpcError,
    Scope, TopicId,
};
use nexus_store::repos::{
    consumer_bus::{ConsumerBus, Principal},
    Agents, Sessions,
};
use serde_json::{json, Value};

fn db(e: NexusError) -> RpcError {
    nexus_error_to_rpc(&e)
}
fn sql(e: libsql::Error) -> RpcError {
    db(NexusError::Store(e.to_string()))
}

pub(super) async fn route(
    state: &AppState,
    caller: &Caller,
    op: &str,
    mut p: Value,
    kind: Option<Kind>,
) -> Result<Value, RpcError> {
    let operator = routing::is_local_operator_caller(caller)
        || device_authority::is_verified_gateway_owner_caller(caller);
    let service = caller.session.0 == GATEWAY_SERVICE_SESSION_ID
        && caller.access.as_deref() == Some("gateway");
    let peer = matches!(caller.access.as_deref(), Some("peer" | "peer:owner"));
    if device_authority::is_verified_device_caller(caller)
        || (peer && !matches!(op, "send" | "receive"))
        || (op == "publishStatus" && !service && !operator)
        || (service && op != "publishStatus")
    {
        return Err(unauthorized(
            "consumer operation not available to this principal",
        ));
    }
    let owner = if operator {
        "local-operator"
    } else if let Some(agent) = &caller.agent_id {
        &agent.0
    } else {
        caller.principal_id.as_deref().unwrap_or(&caller.session.0)
    };
    let mut who = Principal::consumer(owner, &caller.name);
    who.operator = operator;
    who.peer = peer;
    if op == "publishStatus" {
        who.system = true;
        who.name = "nexus";
    }
    let name = match op {
        "send" => p["to"].as_str(),
        "dlq" | "register" => Some(p["name"].as_str().unwrap_or(&caller.name)),
        _ => None,
    };
    let target = if let Some(s) = name {
        if s.is_empty() || s.contains('@') || s.trim() != s || s.len() > 256 {
            return Err(invalid_params("invalid local address"));
        }
        Agents::new(&state.store)
            .find_by_name(s)
            .await
            .map_err(db)?
    } else {
        None
    };
    if let Some(expected) = p.get("targetAgentId") {
        if !peer
            || expected.as_str().is_none()
            || target.as_ref().map(|a| a.agent_id.as_str()) != expected.as_str()
        {
            return Err(unauthorized("recipient changed during peer delivery"));
        }
    }
    let registration;
    if let Some(agent) = &target {
        let aid = agent.agent_id.as_str();
        who.agent = Some(aid);
        if op == "register" && !operator && owner != aid {
            return Err(unauthorized("consumer belongs to another identity"));
        }
        if op == "register" {
            who.owner = aid;
            registration = Sessions::new(&state.store)
                .find_by_agent_id(aid)
                .await
                .map_err(db)?;
            if !registration
                .as_ref()
                .is_some_and(AppState::is_externally_drained_session)
            {
                who.runtime = Some(registration.as_ref().map_or(aid, |r| &r.session_id.0));
            }
        }
        if op == "send" {
            if p.get("channel").is_some() || agent.disabled_at.is_some() {
                return Err(invalid_params("unavailable consumer"));
            }
            let row = Sessions::new(&state.store)
                .find_by_agent_id(aid)
                .await
                .map_err(db)?;
            let external = row
                .as_ref()
                .is_some_and(AppState::is_externally_drained_session);
            let mut rows = state
                .store
                .identity_conn()
                .query(
                    "SELECT ttl FROM bus_consumers WHERE consumer=?1 AND name=?2",
                    libsql::params![aid, name],
                )
                .await
                .map_err(sql)?;
            let ttl = rows
                .next()
                .await
                .map_err(sql)?
                .map(|r| r.get::<i64>(0))
                .transpose()
                .map_err(sql)?;
            drop(rows);
            if !(external && ttl.is_some()) {
                if p.get("ttlMs").is_none() {
                    p["ttlMs"] = json!(ttl.unwrap_or(1_800_000))
                }
                if !p["ttlMs"]
                    .as_i64()
                    .is_some_and(|n| (1..=31_536_000_000).contains(&n))
                {
                    return Err(invalid_params("invalid ttlMs"));
                }
                let id = AgentId(aid.to_string());
                p["origin"] = json!(caller.name);
                p.as_object_mut().unwrap().remove("targetAgentId");
                state.hold_cold_dm_target(None, Some(&id)).await;
                let send_started = std::time::Instant::now();
                let ack = nexus_bus::agent::send_with_kind(
                    state.bus.as_ref(),
                    caller,
                    id.clone(),
                    &p,
                    kind,
                )
                .await
                .map_err(|e| contract_to_rpc(&e))?;
                crate::daemon::delivery_timeline::log_accepted_timed(
                    &ack.message_id.0,
                    &caller.name,
                    &id.0,
                    "dm",
                    send_started.elapsed().as_millis() as u64,
                );
                state.wake_dm_agent(
                    None,
                    Some(id),
                    caller.project.clone(),
                    ack.message_id.clone(),
                );
                return Ok(
                    json!({"id":ack.message_id,"messageId":ack.message_id,"admitted":true,"fanout":ack.fanout}),
                );
            }
        }
    }
    let at = now();
    let adapt = |local: &str, envelope: &Value| {
        let topic = envelope["channel"]
            .as_str()
            .ok_or_else(|| NexusError::Invalid("expected native topic".into()))?;
        let message = Message {
            id: MessageId(local.into()),
            project: ProjectId(caller.project.clone()),
            from: caller.name.clone(),
            scope: Scope::Topic,
            thread: None,
            topic: Some(TopicId(topic.into())),
            body: nexus_bus::agent::render(envelope).map_err(|e| NexusError::Invalid(e.message))?,
            summary: None,
            provenance: Provenance {
                from: caller.name.clone(),
                kind: kind.unwrap_or(if operator { Kind::Human } else { Kind::Agent }),
                locality: caller.locality,
                access: caller.access.clone(),
                thread: None,
                topic: Some(topic.into()),
                stamp: None,
            },
            created_at: at,
            auto_reply: false,
            relay: None,
        };
        let timing = if envelope["headers"]["priority"] == "urgent" {
            DeliveryTiming::default()
        } else {
            DeliveryTiming::YieldTurn
        };
        Ok(json!({"message":message,"deliveryTiming":timing,"busEnvelope":envelope}))
    };
    who.adapter = Some(&adapt);
    let mut reply = ConsumerBus::new(&state.store)
        .request(who, op, p, at)
        .await
        .map_err(db)?;
    if let Some(ids) = reply.as_object_mut().and_then(|v| v.remove("rehydrate")) {
        for pair in ids.as_array().into_iter().flatten() {
            if let (Some(id), Some(consumer)) = (pair[0].as_str(), pair[1].as_str()) {
                state
                    .rehydrate_requeued_agent(id, consumer)
                    .await
                    .map_err(db)?;
            }
        }
    }
    Ok(reply)
}
