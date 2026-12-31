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

#[cfg(unix)]
use std::os::unix::fs::FileTypeExt;
#[cfg(unix)]
use std::os::unix::net::UnixDatagram;
use std::path::Path;

pub(crate) const PACT_TOOL_EVENTS_CHANNEL: &str = "pact.tool_events";
pub(crate) const BOARD_TOOL_BUS_CONSUMER: &str = "lens-board-attribution";
pub(crate) const PACT_TOOL_EVENTS_WAKE_SOCK: &str = "pact-tool-events-wake.sock";
#[cfg(any(not(unix), test))]
pub(crate) const PACT_TOOL_EVENTS_WAKE_UDP: &str = "pact-tool-events-wake.udp";

fn targets_restricted_pact_tool_bus(caller: &Caller, p: &Value) -> bool {
    let ch = p.get("channel").and_then(Value::as_str);
    let name = p.get("name").and_then(Value::as_str);
    let to = p.get("to").and_then(Value::as_str);
    ch == Some(PACT_TOOL_EVENTS_CHANNEL)
        || name == Some(BOARD_TOOL_BUS_CONSUMER)
        || to == Some(BOARD_TOOL_BUS_CONSUMER)
        || caller.name == BOARD_TOOL_BUS_CONSUMER
}

#[cfg(unix)]
fn wake_pact_tool_bus_listener(nexus_home: &Path) {
    let sock_path = nexus_home.join(PACT_TOOL_EVENTS_WAKE_SOCK);
    let Ok(meta) = std::fs::symlink_metadata(&sock_path) else {
        return;
    };
    if meta.file_type().is_symlink() || !meta.file_type().is_socket() {
        return;
    }
    if let Ok(sock) = UnixDatagram::unbound() {
        let _ = sock.set_nonblocking(true);
        let _ = sock.send_to(b"w", &sock_path);
    }
}

#[cfg(not(unix))]
fn wake_pact_tool_bus_listener(nexus_home: &Path) {
    wake_pact_tool_bus_listener_udp(nexus_home);
}

#[cfg(any(not(unix), test))]
fn wake_pact_tool_bus_listener_udp(nexus_home: &Path) {
    let wake_file = nexus_home.join(PACT_TOOL_EVENTS_WAKE_UDP);
    let Ok(meta) = std::fs::symlink_metadata(&wake_file) else {
        return;
    };
    if meta.file_type().is_symlink() || !meta.file_type().is_file() {
        return;
    }
    let Ok(raw) = std::fs::read_to_string(&wake_file) else {
        return;
    };
    let Ok(addr) = raw.trim().parse::<std::net::SocketAddr>() else {
        return;
    };
    if !addr.ip().is_loopback() || addr.port() == 0 {
        return;
    }
    if let Ok(sock) = std::net::UdpSocket::bind((addr.ip(), 0)) {
        let _ = sock.set_nonblocking(true);
        let _ = sock.send_to(b"w", addr);
    }
}

fn db(e: NexusError) -> RpcError {
    nexus_error_to_rpc(&e)
}
fn sql(e: libsql::Error) -> RpcError {
    db(NexusError::Store(e.to_string()))
}

/// Only the live recorder supervisor's verified hook-runner reaches this path.
/// Use the existing board mailbox owner without granting operator authority.
pub(super) async fn recorder_query(
    state: &AppState,
    method: &str,
    params: Value,
) -> Result<Value, RpcError> {
    use base64::{engine::general_purpose::STANDARD, Engine};
    let denied = || unauthorized("expected a board attribution event from the recorder");
    let channel = PACT_TOOL_EVENTS_CHANNEL;
    let name = BOARD_TOOL_BUS_CONSUMER;
    let op = match method {
        "bus.register" if params == json!({"name": name}) => "register",
        "bus.create" if params == json!({"channel": channel, "channelType": "normal"}) => "create",
        "bus.subscribe" if params == json!({"channel": channel, "name": name}) => "subscribe",
        "bus.send" => {
            let key = params["idempotencyKey"].as_str().ok_or_else(denied)?;
            let bytes = params["payload"].as_str().ok_or_else(denied)?;
            if params.as_object().map(|o| o.len()) != Some(4)
                || params["channel"] != channel || params["ttlMs"] != 86_400_000
                || !key.starts_with("pact-bus:") || bytes.len() > 1024 * 1024
            {
                return Err(denied());
            }
            let raw = STANDARD.decode(bytes).map_err(|_| denied())?;
            let event: Value = serde_json::from_slice(&raw).map_err(|_| denied())?;
            let agent = event["agentId"].as_str().filter(|s| !s.is_empty()).ok_or_else(denied)?;
            let sid = event["sessionId"].as_str().filter(|s| !s.is_empty()).ok_or_else(denied)?;
            if event["schemaVersion"] != 1 || event["source"] != "pact.bus"
                || event["kind"] != "cmd.exec" || event["idempotencyKey"] != key
                || !event["payload"]["command"].is_string()
            {
                return Err(denied());
            }
            let session = Sessions::new(&state.store)
                .find_by_session_id(&nexus_contracts::SessionId(sid.into()))
                .await.map_err(db)?.ok_or_else(denied)?;
            if session.agent_id.as_deref() != Some(agent) {
                return Err(denied());
            }
            "send"
        }
        _ => return Err(denied()),
    };
    let sender = if op == "send" { "pact-recorder" } else { name };
    let who = Principal::consumer("local-operator", sender);
    let reply = ConsumerBus::new(&state.store).request(who, op, params, now()).await.map_err(db)?;
    if op == "send" && reply["fanout"].as_u64().unwrap_or(0) > 0 {
        wake_pact_tool_bus_listener(Path::new(state.nexus_home()));
    }
    Ok(reply)
}

pub(super) async fn route(
    state: &AppState,
    caller: &Caller,
    op: &str,
    mut p: Value,
    kind: Option<Kind>,
) -> Result<Value, RpcError> {
    let delegated_system = caller.tier == nexus_contracts::Tier::System
        && caller.locality == nexus_contracts::Locality::Local
        && caller.agent_id.is_some()
        && caller.access.as_deref()
            == Some(super::system_identities::DELEGATED_FULL_OPERATOR_ACCESS)
        && !device_authority::is_verified_device_caller(caller);
    let operator = routing::is_local_operator_caller(caller)
        || delegated_system
        || device_authority::is_verified_gateway_owner_caller(caller);
    let service = caller.session.0 == GATEWAY_SERVICE_SESSION_ID
        && caller.access.as_deref() == Some("gateway");
    let peer = matches!(caller.access.as_deref(), Some("peer" | "peer:owner"));
    let local_operator_only = (routing::is_local_operator_caller(caller) || delegated_system)
        && !peer
        && !service
        && !device_authority::is_verified_device_caller(caller);
    if targets_restricted_pact_tool_bus(caller, &p) && !local_operator_only {
        return Err(unauthorized(
            "pact.tool_events channel and board attribution consumer are restricted to local operator principals",
        ));
    }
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
                kind: kind.unwrap_or(if delegated_system {
                    Kind::System
                } else if operator {
                    Kind::Human
                } else {
                    Kind::Agent
                }),
                locality: caller.locality,
                access: caller.access.clone(),
                via: None,
                node: None,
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
    let is_pact_tool_send = op == "send"
        && p.get("channel").and_then(Value::as_str) == Some(PACT_TOOL_EVENTS_CHANNEL);
    who.adapter = Some(&adapt);
    let mut reply = ConsumerBus::new(&state.store)
        .request(who, op, p, at)
        .await
        .map_err(db)?;
    if is_pact_tool_send && reply.get("fanout").and_then(Value::as_u64).unwrap_or(0) > 0 {
        wake_pact_tool_bus_listener(Path::new(state.nexus_home()));
    }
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

#[cfg(test)]
mod tests {
    use super::*;
    use nexus_contracts::{Locality, SessionId, Tier};
    use std::sync::Arc;
    use std::time::Duration;

    fn local_operator_caller(name: &str) -> Caller {
        Caller {
            name: name.to_string(),
            project: "default".to_string(),
            session: SessionId("local-operator".to_string()),
            agent_id: None,
            principal_id: None,
            locality: Locality::Local,
            access: Some("local-operator".to_string()),
            tier: Tier::Admin,
        }
    }

    fn agent_caller(name: &str) -> Caller {
        Caller {
            name: name.to_string(),
            project: "default".to_string(),
            session: SessionId("s_agent_1".to_string()),
            agent_id: Some(AgentId("a_agent_1".to_string())),
            principal_id: None,
            locality: Locality::Local,
            access: Some("agent".to_string()),
            tier: Tier::Agent,
        }
    }

    fn peer_caller() -> Caller {
        Caller {
            name: "remote-peer".to_string(),
            project: "default".to_string(),
            session: SessionId("s_peer_1".to_string()),
            agent_id: None,
            principal_id: Some("peer_1".to_string()),
            locality: Locality::External,
            access: Some("peer".to_string()),
            tier: Tier::Agent,
        }
    }

    fn gateway_service_caller() -> Caller {
        Caller {
            name: "gateway".to_string(),
            project: "default".to_string(),
            session: SessionId(GATEWAY_SERVICE_SESSION_ID.to_string()),
            agent_id: None,
            principal_id: None,
            locality: Locality::Local,
            access: Some("gateway".to_string()),
            tier: Tier::Admin,
        }
    }

    #[tokio::test]
    async fn recorder_tool_events_only_reach_the_board_for_the_matching_session() {
        use base64::{engine::general_purpose::STANDARD, Engine};
        let dir = tempfile::tempdir().unwrap();
        let db = nexus_store::daemon_store::DaemonStore::open(
            dir.path().join("nexus.db").to_str().unwrap(),
        ).await.unwrap();
        let state = AppState::wire(Arc::new(db.compatibility_store()), &nexus_common::Config::default())
            .with_nexus_home(dir.path().to_string_lossy().into_owned());
        Sessions::new(&state.store).create_bound_agent_session(nexus_store::repos::NewSession {
            session_id: SessionId("s_worker".into()), name: Some("worker".into()),
            agent: None, kind: "agent".into(), role: None, tier: "agent".into(),
            harness_session_id: None, client_key: None, cwd: None, project: "default".into(),
            transport: None,
        }, "a_worker").await.unwrap();
        let name = BOARD_TOOL_BUS_CONSUMER;
        let channel = PACT_TOOL_EVENTS_CHANNEL;
        for (method, params) in [
            ("bus.register", json!({"name":name})),
            ("bus.create", json!({"channel":channel,"channelType":"normal"})),
            ("bus.subscribe", json!({"channel":channel,"name":name})),
        ] {
            recorder_query(&state, method, params).await.unwrap();
        }
        let send = |agent: &str| {
            let key = "pact-bus:a_worker:call";
            let event = json!({"schemaVersion":1, "kind":"cmd.exec", "source":"pact.bus",
                "sessionId":"s_worker", "agentId":agent, "idempotencyKey":key,
                "timestampMs":100, "payload":{"command":"git status"}});
            json!({"channel":channel, "payload":STANDARD.encode(event.to_string()),
                   "ttlMs":86400000, "idempotencyKey":key})
        };
        let mut redirected = send("a_worker");
        redirected["to"] = json!("other");
        for (method, params) in [
            ("bus.send", redirected),
            ("bus.send", send("a_other")),
            ("bus.register", json!({"name":"other"})),
            ("bus.subscribe", json!({"channel":"other","name":name})),
            ("bus.receive", json!({"channel":channel,"name":name})),
        ] {
            assert!(recorder_query(&state, method, params).await.is_err());
        }
        for _ in 0..2 {
            let reply = recorder_query(&state, "bus.send", send("a_worker")).await.unwrap();
            assert_eq!(reply["fanout"], 1);
        }
        let board = local_operator_caller(name);
        let reply = route(&state, &board, "receive", json!({"name":name,"channel":channel}), None)
            .await.unwrap();
        assert_eq!(reply["deliveries"].as_array().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn pact_tool_events_channel_restricts_unauthorized_principals_and_supports_operator_e2e() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("nexus.db");
        let db = nexus_store::daemon_store::DaemonStore::open(db_path.to_str().unwrap())
            .await
            .expect("open daemon store");
        let store = db.compatibility_store();
        let state = AppState::wire(Arc::new(store), &nexus_common::Config::default())
            .with_nexus_home(dir.path().to_string_lossy().into_owned());

        let agent = agent_caller("sneaky-agent");
        let peer = peer_caller();
        let gw = gateway_service_caller();
        let op = local_operator_caller("pact-recorder");
        let board = local_operator_caller(BOARD_TOOL_BUS_CONSUMER);

        // Unauthorized principals cannot create, register, subscribe, send, receive, ack, or nack.
        for caller in [&agent, &peer, &gw] {
            for (method, params) in [
                ("create", json!({"channel": PACT_TOOL_EVENTS_CHANNEL, "channelType": "normal"})),
                ("register", json!({"name": BOARD_TOOL_BUS_CONSUMER})),
                ("subscribe", json!({"channel": PACT_TOOL_EVENTS_CHANNEL, "name": BOARD_TOOL_BUS_CONSUMER})),
                ("send", json!({"channel": PACT_TOOL_EVENTS_CHANNEL, "payload": "e30=", "ttlMs": 60000})),
                ("receive", json!({"channel": PACT_TOOL_EVENTS_CHANNEL, "name": BOARD_TOOL_BUS_CONSUMER})),
                ("ack", json!({"ids": ["d1"], "name": BOARD_TOOL_BUS_CONSUMER})),
                ("nack", json!({"ids": ["d1"], "name": BOARD_TOOL_BUS_CONSUMER})),
            ] {
                let err = route(&state, caller, method, params, None)
                    .await
                    .expect_err(&format!("{method} should be denied for {}", caller.name));
                assert!(
                    err.message.contains("restricted") || err.message.contains("not available"),
                    "unexpected error for {} {}: {:?}",
                    caller.name,
                    method,
                    err
                );
            }
        }

        // Bind wake socket to verify push-wake datagram on fanout >= 1.
        #[cfg(unix)]
        let wake_sock = {
            let wake_path = dir.path().join(PACT_TOOL_EVENTS_WAKE_SOCK);
            let sock = UnixDatagram::bind(&wake_path).expect("bind wake sock");
            sock.set_read_timeout(Some(Duration::from_millis(500)))
                .expect("set timeout");
            sock
        };

        // Create channel first; send with 0 subscribers yields fanout == 0 and MUST NOT
        // poison bus_receipts for the same idempotencyKey once a subscriber joins.
        route(
            &state,
            &op,
            "create",
            json!({"channel": PACT_TOOL_EVENTS_CHANNEL, "channelType": "normal"}),
            None,
        )
        .await
        .expect("create channel");
        let send_params = json!({
            "channel": PACT_TOOL_EVENTS_CHANNEL,
            "payload": "eyJraW5kIjoiY21kLmV4ZWMifQ==",
            "ttlMs": 60000,
            "idempotencyKey": "pact-bus:inv1:call1",
        });
        let zero_fanout = route(&state, &op, "send", send_params.clone(), None)
            .await
            .expect("send with zero subscribers");
        assert_eq!(zero_fanout["fanout"], json!(0));

        // Register + subscribe durable board consumer.
        route(
            &state,
            &op,
            "register",
            json!({"name": BOARD_TOOL_BUS_CONSUMER}),
            None,
        )
        .await
        .expect("register consumer");
        route(
            &state,
            &op,
            "subscribe",
            json!({"channel": PACT_TOOL_EVENTS_CHANNEL, "name": BOARD_TOOL_BUS_CONSUMER}),
            None,
        )
        .await
        .expect("subscribe consumer");

        // Retry with the EXACT SAME idempotencyKey -> fanout == 1 and wake datagram arrives!
        let first = route(&state, &op, "send", send_params.clone(), None)
            .await
            .expect("first send after subscribe");
        assert_eq!(first["fanout"], json!(1));
        #[cfg(unix)]
        {
            let mut wake_buf = [0u8; 8];
            let (n, _) = wake_sock.recv_from(&mut wake_buf).expect("wake datagram");
            assert_eq!(n, 1);
            assert_eq!(wake_buf[0], b'w');
        }

        // Duplicate send with same top-level idempotencyKey + payload deduplicates via bus_receipts.
        let dup = route(&state, &op, "send", send_params, None)
            .await
            .expect("duplicate send");
        assert_eq!(dup["messageId"], first["messageId"]);

        // Board consumer receives exactly 1 delivery and settles via ids: [id].
        let page = route(
            &state,
            &board,
            "receive",
            json!({"channel": PACT_TOOL_EVENTS_CHANNEL, "name": BOARD_TOOL_BUS_CONSUMER, "limit": 10}),
            None,
        )
        .await
        .expect("receive");
        let deliveries = page["deliveries"].as_array().expect("deliveries array");
        assert_eq!(deliveries.len(), 1);
        let delivery_id = deliveries[0]["id"].as_str().expect("delivery id");
        let seq = deliveries[0]["sequence"].as_i64().expect("seq");

        let ack = route(
            &state,
            &board,
            "ack",
            json!({"ids": [delivery_id], "name": BOARD_TOOL_BUS_CONSUMER}),
            None,
        )
        .await
        .expect("ack");
        assert_eq!(ack["count"], json!(1));
        assert!(ack["cursor"].as_i64().unwrap_or(0) >= seq);

        // Next receive returns empty.
        let empty = route(
            &state,
            &board,
            "receive",
            json!({"channel": PACT_TOOL_EVENTS_CHANNEL, "name": BOARD_TOOL_BUS_CONSUMER, "limit": 10}),
            None,
        )
        .await
        .expect("empty receive");
        assert_eq!(empty["deliveries"].as_array().unwrap().len(), 0);
    }

    #[test]
    fn wake_pact_tool_bus_listener_udp_sends_loopback_and_rejects_non_loopback() {
        let dir = tempfile::tempdir().expect("tempdir");
        let wake_file = dir.path().join(PACT_TOOL_EVENTS_WAKE_UDP);

        // Missing file is a clean no-op.
        wake_pact_tool_bus_listener_udp(dir.path());

        // Loopback UDP listener receives the single-byte wake datagram.
        let listener = std::net::UdpSocket::bind("127.0.0.1:0").expect("bind loopback udp");
        listener
            .set_read_timeout(Some(Duration::from_millis(500)))
            .expect("set timeout");
        let addr = listener.local_addr().expect("local addr");
        std::fs::write(&wake_file, format!("{addr}\n")).expect("write wake file");
        wake_pact_tool_bus_listener_udp(dir.path());

        let mut buf = [0u8; 8];
        let (n, _) = listener.recv_from(&mut buf).expect("udp wake datagram");
        assert_eq!(n, 1);
        assert_eq!(buf[0], b'w');

        // Non-loopback or zero-port targets are ignored without sending.
        std::fs::write(&wake_file, "198.51.100.10:9\n").expect("write non-loopback");
        wake_pact_tool_bus_listener_udp(dir.path());
        std::fs::write(&wake_file, "127.0.0.1:0\n").expect("write zero port");
        wake_pact_tool_bus_listener_udp(dir.path());
    }
}
