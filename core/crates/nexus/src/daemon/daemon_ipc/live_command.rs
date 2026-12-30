//! Signed local-operator reverse command path (`live.command`, `live.command.status`,
//! `local.operator.proof.register`, `local.operator.proof.verify`).
//!
//! Security boundary:
//! - Only a local non-agent, non-plugin human UI process (OS-peer same-UID, excluded from
//!   registered plugins and managed agent process trees) can register its ephemeral in-memory
//!   Ed25519 public key via `local.operator.proof.register`.
//! - The same per-boot key signs both `bridge.connect` (checked by the bridge via
//!   `local.operator.proof.verify`) and every `live.command` / `live.command.status` call.
//! - The bridge never holds the private key; it forwards `{ callId, method, params, operatorProof }`
//!   unchanged. Any agent, other plugin, or unsigned bridge call is refused with an explicit reason.

use serde::Deserialize;
use serde_json::{json, Value};

use nexus_common::now;
use nexus_contracts::events::WsEvent;
use nexus_contracts::ids::{SessionId, ThreadId};
use nexus_contracts::ports::EventSink as _;
use nexus_contracts::{codes, Caller, Kind, Request, Tier, JSONRPC_VERSION};

use super::{
    calling_plugin, failure, local_operator_display_name,
    DaemonIpcBootSecrets, DaemonIpcCaller, DaemonIpcResponse, PeerProvenance,
    ProcessProvenanceProbe, LOCAL_OPERATOR_SESSION_ID,
};
use crate::daemon::hook_decisions::{DecisionReplyPayload, DecisionReplyResult};
use crate::daemon::operator_proof::{
    canonical_target_digest, CommandSlot, InFlightCommandResult, OperatorProofError,
    SignedOperatorProof,
};
use nexus_store::repos::scheduled_jobs::{LiveCommandOutcomeRow, LiveCommandOutcomes};
use crate::daemon::routing::{route_request, route_request_with_provenance};
use crate::daemon::AppState;

struct LiveSpawnOutcomeCtx {
    call_id: String,
    target_digest: String,
    reserved_session_id: std::sync::Mutex<Option<SessionId>>,
}

tokio::task_local! {
    static LIVE_SPAWN_OUTCOME_CTX: LiveSpawnOutcomeCtx;
}

pub(crate) fn take_reserved_live_spawn_session() -> Option<SessionId> {
    LIVE_SPAWN_OUTCOME_CTX
        .try_with(|ctx| {
            ctx.reserved_session_id
                .lock()
                .ok()
                .and_then(|mut g| g.take())
        })
        .ok()
        .flatten()
}

pub(crate) fn current_live_spawn_outcome_ctx() -> Option<(String, String)> {
    LIVE_SPAWN_OUTCOME_CTX
        .try_with(|ctx| (ctx.call_id.clone(), ctx.target_digest.clone()))
        .ok()
}

const ALLOWED_LIVE_COMMAND_METHODS: [&str; 46] = [
    "chat.prompt",
    "chat.send",
    "chat.stop",
    "chat.steer",
    "chat.compact",
    "question.answer",
    "agent.model",
    "agent.effort",
    "message.post",
    "message.dm",
    "thread.new",
    "thread.rename",
    "thread.delete",
    "thread.archive",
    "thread.addMember",
    "thread.removeMember",
    "thread.metadata.set",
    "topic.subscribe",
    "topic.unsubscribe",
    "unread.seen",
    "agent.spawn",
    "agent.stop",
    "agent.evict",
    "agent.delete",
    "agent.resume",
    "agent.restart",
    "jobs.create",
    "jobs.update",
    "jobs.pause",
    "jobs.resume",
    "jobs.delete",
    "jobs.runNow",
    "jobs.set_muted",
    "settings.agentMemory.set",
    "settings.agentMemory.setAgent",
    "settings.agentMemory.deleteAgent",
    "mcp_hub.grant",
    "mcp_hub.revoke",
    "mcp_hub.reset",
    "mcp_hub.set_global",
    "owner.profile.update",
    "metadata.set",
    "admin.dlq.requeue",
    "admin.dlq.purge",
    "permissions.autoApprove.set",
    "notification.mark_read",
];

pub fn all_live_command_methods() -> Vec<&'static str> {
    ALLOWED_LIVE_COMMAND_METHODS
        .iter()
        .copied()
        .chain(
            crate::daemon::accounts_bridge::ACCOUNTS_LIVE_COMMAND_METHODS
                .iter()
                .copied(),
        )
        .collect()
}

pub(super) fn is_operator_proof_or_live_command_method(method: &str) -> bool {
    matches!(
        method,
        "local.operator.proof.register"
            | "local.operator.proof.verify"
            | "live.command"
            | "live.command.status"
    )
}

fn proof_failure(request_id: String, err: OperatorProofError) -> DaemonIpcResponse {
    failure(request_id, codes::FORBIDDEN, err.message())
}

fn verified_proof(
    state: &AppState, secrets: Option<&DaemonIpcBootSecrets>, raw: Option<&Value>,
    action: &str, target: &Value,
) -> Result<(SignedOperatorProof, String), OperatorProofError> {
    let proof = SignedOperatorProof::from_wire_value(raw.ok_or(OperatorProofError::Missing)?)?;
    if let Some(secrets) = secrets {
        state.operator_proofs.bind_daemon_boot_id(&secrets.daemon_boot_id);
    }
    let digest = canonical_target_digest(target);
    state.operator_proofs.verify_proof(&proof, action, &digest, now())?;
    Ok((proof, digest))
}

pub(super) fn operator_caller(state: &AppState) -> Caller {
    Caller {
        agent_id: None,
        session: SessionId(LOCAL_OPERATOR_SESSION_ID.to_string()),
        name: local_operator_display_name(),
        project: state.project.clone(),
        tier: Tier::Admin,
        locality: Default::default(),
        access: None,
        principal_id: None,
    }
}

/// Check whether `pid` or any of its ancestors belongs to a managed agent process in the daemon's
/// live runtime registry.
pub(super) async fn require_unmanaged(
    state: &AppState,
    pid: u32,
    probe: &dyn ProcessProvenanceProbe,
    method: &str,
) -> Result<(), String> {
    let mut pids = vec![pid];
    let mut cursor = pid;
    for _ in 0..32 {
        match probe.inspect_process(cursor).ok().and_then(|snap| snap.ppid) {
            Some(ppid) if ppid > 1 && ppid != cursor => {
                pids.push(ppid);
                cursor = ppid;
            }
            _ => break,
        }
    }
    let active_pids = nexus_store::repos::AgentRuntimes::new(&state.store)
        .list_active_runtime_pids()
        .await
        .map_err(|_| "runtime ownership unavailable")?;
    if active_pids.iter().any(|(_, p)| pids.contains(p)) {
        return Err(format!("agent_process_forbidden: managed agent processes cannot invoke {method}"));
    }
    Ok(())
}

async fn denied_operator(
    state: &AppState, caller: Option<&DaemonIpcCaller>, peer: &PeerProvenance,
    probe: &dyn ProcessProvenanceProbe, method: &str,
) -> Option<String> {
    if caller.is_some_and(|c| c.kind == Kind::Agent || c.agent_id.is_some()) {
        return Some(format!("agent_forbidden: agents cannot invoke {method}"));
    }
    require_unmanaged(state, peer.pid()?, probe, method).await.err()
}

/// `local.operator.proof.register`: register Electron's ephemeral per-boot Ed25519 public key.
/// Strictly refuses plugins, agents, and managed agent process trees.
pub(super) async fn handle_register_operator_key(
    state: &AppState,
    request_id: String,
    caller: Option<DaemonIpcCaller>,
    provenance: &PeerProvenance,
    probe: &dyn ProcessProvenanceProbe,
    params: Value,
    boot_secrets: Option<&DaemonIpcBootSecrets>,
) -> DaemonIpcResponse {
    if let Some(plugin) = calling_plugin(state, provenance, probe) {
        return failure(
            request_id,
            codes::FORBIDDEN,
            format!(
                "plugin_forbidden: plugin '{plugin}' cannot register a local operator key"
            ),
        );
    }
    if caller.as_ref().is_some_and(|c| {
        c.kind == Kind::Agent
            || c.agent_id.is_some()
            || c.session_id
                .as_deref()
                .is_some_and(|s| !s.is_empty() && s != LOCAL_OPERATOR_SESSION_ID)
    }) {
        return failure(
            request_id,
            codes::FORBIDDEN,
            "agent_forbidden: agents cannot register a local operator key",
        );
    }
    let Some(peer_pid) = provenance.pid() else {
        return failure(
            request_id,
            codes::UNAUTHORIZED,
            "peer_pid_required: OS peer PID is required to register a local operator key",
        );
    };
    if let Err(reason) = require_unmanaged(state, peer_pid, probe, "local.operator.proof.register").await {
        return failure(request_id, codes::FORBIDDEN, reason);
    }

    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    struct RegisterKeyParams {
        pubkey: String,
    }
    let req: RegisterKeyParams = match serde_json::from_value(params) {
        Ok(r) => r,
        Err(err) => {
            return failure(
                request_id,
                codes::INVALID_PARAMS,
                format!("invalid local.operator.proof.register params: {err}"),
            );
        }
    };
    if let Some(secrets) = boot_secrets {
        state
            .operator_proofs
            .bind_daemon_boot_id(&secrets.daemon_boot_id);
    }
    #[cfg(target_os = "linux")]
    let registered = {
        let binding = match super::desktop_peer::verify(state, provenance, probe).await {
            Ok(binding) => binding,
            Err(reason) => return failure(request_id, codes::FORBIDDEN, reason),
        };
        state.operator_proofs.enroll_desktop(&req.pubkey, binding, probe, now())
    };
    #[cfg(not(target_os = "linux"))]
    let registered = state.operator_proofs.register_operator_pubkey(&req.pubkey, peer_pid, now());
    match registered {
        Ok(attestation) => DaemonIpcResponse::success(
            request_id,
            json!({
                "ok": true,
                "daemonBootId": attestation.daemon_boot_id,
                "attestation": attestation,
            }),
        ),
        Err(err) => proof_failure(request_id, err),
    }
}

/// `local.operator.proof.verify`: verify a signed operator proof for `bridge.connect` (or another
/// explicitly named local operator action) so the bridge never needs a separate secret or proof
/// format.
pub(super) async fn handle_verify_operator_proof(
    state: &AppState,
    request_id: String,
    params: Value,
    _boot_secrets: Option<&DaemonIpcBootSecrets>,
    _caller: Option<&DaemonIpcCaller>,
    _probe: &dyn ProcessProvenanceProbe,
) -> DaemonIpcResponse {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    struct VerifyProofParams {
        action: String,
        #[serde(default)]
        target: Value,
        operator_proof: Option<Value>,
    }
    let req: VerifyProofParams = match serde_json::from_value(params) {
        Ok(r) => r,
        Err(err) => {
            return failure(
                request_id,
                codes::INVALID_PARAMS,
                format!("invalid local.operator.proof.verify params: {err}"),
            );
        }
    };
    if req.action.trim().is_empty() {
        return failure(
            request_id,
            codes::INVALID_PARAMS,
            "action is required for local.operator.proof.verify",
        );
    }
    #[cfg(target_os = "linux")]
    let verified = {
        if _caller.and_then(|c| c.access.as_deref()) != Some("system:plugin:lens")
            || req.action != "bridge.connect"
        {
            return failure(request_id, codes::FORBIDDEN, "verified desktop bridge required");
        }
        let proof = match SignedOperatorProof::from_wire_value(&req.operator_proof.unwrap_or_default()) {
            Ok(proof) => proof,
            Err(err) => return proof_failure(request_id, err),
        };
        let binding = match super::desktop_peer::verify_live(state, proof.attestation.pid, _probe).await {
            Ok(binding) => binding,
            Err(reason) => return failure(request_id, codes::FORBIDDEN, reason),
        };
        state.operator_proofs.verify_desktop(binding, &proof, &req.action, &req.target, now())
            .map(|_| proof)
    };
    #[cfg(not(target_os = "linux"))]
    let verified = verified_proof(state, _boot_secrets, req.operator_proof.as_ref(), req.action.trim(), &req.target)
        .map(|(proof, _)| proof);
    match verified {
        Ok(proof) => DaemonIpcResponse::success(
            request_id,
            json!({
                "ok": true,
                "valid": true,
                "daemonBootId": proof.daemon_boot_id,
                "pid": proof.attestation.pid,
                "action": proof.action,
            }),
        ),
        Err(err) => proof_failure(request_id, err),
    }
}

/// `live.command`: execute an operator-signed reverse command (`chat.send`, `chat.stop`,
/// `chat.steer`, `question.answer`, `agent.model`, `agent.effort`, and agent lifecycle controls).
pub(super) async fn handle_live_command(
    state: &AppState,
    request_id: String,
    caller: Option<DaemonIpcCaller>,
    provenance: &PeerProvenance,
    probe: &dyn ProcessProvenanceProbe,
    params: Value,
    boot_secrets: Option<&DaemonIpcBootSecrets>,
    pending: Option<&mut Option<super::NewCommandIntent>>,
) -> DaemonIpcResponse {
    if let Some(reason) = denied_operator(state, caller.as_ref(), provenance, probe, "live.command").await {
        return failure(request_id, codes::FORBIDDEN, reason);
    }
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    struct LiveCommandParams {
        call_id: String,
        method: String,
        #[serde(default)]
        params: Value,
        operator_proof: Option<Value>,
    }
    let req: LiveCommandParams = match serde_json::from_value(params) {
        Ok(r) => r,
        Err(err) => {
            return failure(
                request_id,
                codes::INVALID_PARAMS,
                format!("invalid live.command params: {err}"),
            );
        }
    };
    let call_id = req.call_id.trim().to_string();
    if call_id.is_empty() || call_id.len() > 256 {
        return failure(
            request_id,
            codes::INVALID_PARAMS,
            "callId must be 1..=256 characters",
        );
    }
    let method = req.method.trim().to_string();
    if !ALLOWED_LIVE_COMMAND_METHODS.contains(&method.as_str())
        && !crate::daemon::accounts_bridge::is_accounts_live_command_method(&method)
    {
        return failure(
            request_id,
            codes::METHOD_NOT_FOUND,
            format!("unsupported live.command method: {method}"),
        );
    }

    let payload = json!({"callId":call_id, "method":method, "params":req.params});
    let (proof, expected_digest) = match verified_proof(state, boot_secrets, req.operator_proof.as_ref(), "live.command", &payload) {
        Ok(verified) => verified,
        Err(err) => return proof_failure(request_id, err),
    };

    if method == nexus_store::command_kinds::thread::RENAME && req.params.get("expectedThreadId").is_some() {
        let fields = ["expectedThreadId", "name", "newName"];
        if req.params.as_object().map(|p| p.len()) != Some(fields.len()) ||
            !fields.into_iter().all(|k| req.params[k].as_str().is_some_and(|v|
                !v.trim().is_empty() && v.len() <= 1024 && v.trim() == v)) {
            return failure(request_id, codes::INVALID_PARAMS, "invalid object fields");
        }
        let operator = operator_caller(state);
        if let Err(e) = nexus_identity::permissions::authorize(&operator, "thread.write") {
            return failure(request_id, codes::FORBIDDEN, e.to_string());
        }
        let ack = json!({"accepted":true, "callId":call_id, "target":req.params["expectedThreadId"],
            "generation":proof.daemon_boot_id});
        let row = super::command_row(Some(super::operator_evidence(&operator)),
            format!("object:{call_id}"), method, req.params, None);
        let reply = DaemonIpcResponse::success(request_id, ack);
        if let Some(slot) = pending {
            *slot = Some(row);
            return reply;
        }
        let mut single = super::Admissions { rows: vec![row], replies: vec![reply] };
        single.commit(state, &proof.daemon_boot_id).await;
        return single.replies.pop().unwrap();
    }

    // Single-flight idempotent admission for `callId`:
    // 1. If completed in memory with matching digest -> replay outcome immediately.
    // 2. If another request with the same `callId` is currently executing -> wait for it
    //    instead of running a duplicate command concurrently.
    // 3. If `callId` was already committed in SQLite (e.g. lost reply across daemon restart)
    //    -> verify digest, warm memory cache, and replay outcome without executing again.
    let _flight_guard = loop {
        match state
            .operator_proofs
            .begin_command(&call_id, &expected_digest)
        {
            Ok(CommandSlot::Completed(existing)) => {
                return DaemonIpcResponse::success(request_id, existing);
            }
            Ok(CommandSlot::Wait(mut rx)) => {
                let _ = rx.wait_for(|v| v.is_some()).await;
                if let Some(InFlightCommandResult::Completed(existing)) = rx.borrow().clone() {
                    return DaemonIpcResponse::success(request_id, existing);
                }
                continue;
            }
            Ok(CommandSlot::Owner(guard)) => break guard,
            Err(err) => return proof_failure(request_id, err),
        }
    };

    if let Ok(Some(persisted)) = LiveCommandOutcomes::new(&state.store).get(&call_id).await {
        if persisted.target_digest != expected_digest {
            return proof_failure(request_id, OperatorProofError::TargetDigestMismatch);
        }
        // Pass ignore_in_flight=true because `_flight_guard` belongs to this replay inspection,
        // not to an actively executing initial command.
        if let Some(resolved) = reconcile_persisted_outcome(state, &persisted, true).await {
            if !is_unresolved_outcome(&resolved) {
                _flight_guard.complete(expected_digest, resolved.clone());
                return DaemonIpcResponse::success(request_id, resolved);
            }
            if persisted.method == "thread.new"
                && resolved.get("status").and_then(Value::as_str) == Some("syncing")
            {
                return failure(
                    request_id,
                    codes::INTERNAL_ERROR,
                    "thread creation is still syncing routing state; retry after recovery",
                );
            }
            return DaemonIpcResponse::success(request_id, resolved);
        }
    }

    let persist_call_id = call_id.clone();
    let persist_digest = expected_digest.clone();
    let op_caller = operator_caller(state);
    let response = match method.as_str() {
        "chat.prompt" => {
            Box::pin(dispatch_chat_prompt(
                state,
                request_id,
                op_caller,
                call_id,
                expected_digest,
                req.params,
            ))
            .await
        }
        "chat.send" => {
            Box::pin(dispatch_chat_send(
                state,
                request_id,
                op_caller,
                call_id,
                expected_digest,
                req.params,
            ))
            .await
        }
        "chat.stop" => {
            Box::pin(dispatch_chat_stop(
                state,
                request_id,
                op_caller,
                call_id,
                expected_digest,
                req.params,
            ))
            .await
        }
        "chat.steer" => {
            Box::pin(dispatch_routed_command(
                state,
                request_id,
                op_caller,
                call_id,
                expected_digest,
                "steer",
                req.params,
            ))
            .await
        }
        "chat.compact" => {
            Box::pin(dispatch_chat_compact(
                state,
                request_id,
                op_caller,
                call_id,
                expected_digest,
                req.params,
            ))
            .await
        }
        "question.answer" => {
            Box::pin(dispatch_question_answer(
                state,
                request_id,
                call_id,
                expected_digest,
                req.params,
            ))
            .await
        }
        "agent.model" => {
            Box::pin(dispatch_agent_model(
                state,
                request_id,
                op_caller,
                call_id,
                expected_digest,
                req.params,
            ))
            .await
        }
        "agent.effort" => {
            Box::pin(dispatch_agent_effort(
                state,
                request_id,
                op_caller,
                call_id,
                expected_digest,
                req.params,
            ))
            .await
        }
        "message.post" => {
            Box::pin(dispatch_message_send(
                state,
                request_id,
                op_caller,
                call_id,
                expected_digest,
                true,
                req.params,
            ))
            .await
        }
        "message.dm" => {
            Box::pin(dispatch_message_send(
                state,
                request_id,
                op_caller,
                call_id,
                expected_digest,
                false,
                req.params,
            ))
            .await
        }
        "thread.new" => {
            Box::pin(dispatch_thread_new(
                state,
                request_id,
                op_caller,
                call_id,
                expected_digest,
                req.params,
            ))
            .await
        }
        "thread.rename"
        | "thread.delete"
        | "thread.archive"
        | "thread.addMember"
        | "thread.removeMember" => {
            Box::pin(dispatch_routed_command(
                state,
                request_id,
                op_caller,
                call_id,
                expected_digest,
                method.as_str(),
                req.params,
            ))
            .await
        }
        "thread.metadata.set" => {
            Box::pin(dispatch_thread_metadata_set(
                state,
                request_id,
                op_caller,
                call_id,
                expected_digest,
                req.params,
            ))
            .await
        }
        "topic.subscribe" => {
            Box::pin(dispatch_routed_command(
                state,
                request_id,
                op_caller,
                call_id,
                expected_digest,
                "subscribe",
                req.params,
            ))
            .await
        }
        "topic.unsubscribe" => {
            Box::pin(dispatch_routed_command(
                state,
                request_id,
                op_caller,
                call_id,
                expected_digest,
                "unsubscribe",
                req.params,
            ))
            .await
        }
        "unread.seen" => {
            Box::pin(dispatch_unread_seen(
                state,
                request_id,
                op_caller,
                call_id,
                expected_digest,
                req.params,
            ))
            .await
        }
        "agent.spawn" => {
            let resp = Box::pin(dispatch_agent_spawn(
                state,
                request_id,
                op_caller,
                call_id,
                expected_digest,
                req.params,
            ))
            .await;
            state.core_events.request_health_refresh();
            resp
        }
        "agent.stop" => {
            let resp = Box::pin(dispatch_agent_stop(
                state,
                request_id,
                op_caller,
                call_id,
                expected_digest,
                req.params,
            ))
            .await;
            state.core_events.request_health_refresh();
            resp
        }
        "agent.evict" => {
            let resp = Box::pin(dispatch_routed_command(
                state,
                request_id,
                op_caller,
                call_id,
                expected_digest,
                "admin.evict",
                req.params,
            ))
            .await;
            state.core_events.request_health_refresh();
            resp
        }
        "agent.delete" => {
            let resp = Box::pin(dispatch_agent_delete(
                state,
                request_id,
                op_caller,
                call_id,
                expected_digest,
                req.params,
            ))
            .await;
            state.core_events.request_health_refresh();
            resp
        }
        "agent.resume" => {
            let resp = Box::pin(dispatch_routed_command(
                state,
                request_id,
                op_caller,
                call_id,
                expected_digest,
                "revive",
                req.params,
            ))
            .await;
            state.core_events.request_health_refresh();
            resp
        }
        "agent.restart" => {
            let resp = Box::pin(dispatch_routed_command(
                state,
                request_id,
                op_caller,
                call_id,
                expected_digest,
                "restart",
                req.params,
            ))
            .await;
            state.core_events.request_health_refresh();
            resp
        }
        "jobs.create" => {
            Box::pin(dispatch_jobs_create(
                state,
                request_id,
                op_caller,
                call_id.clone(),
                expected_digest.clone(),
                req.params,
            ))
            .await
        }
        "jobs.update"
        | "jobs.pause"
        | "jobs.resume"
        | "jobs.delete"
        | "jobs.runNow"
        | "jobs.set_muted"
        | "mcp_hub.grant"
        | "mcp_hub.revoke"
        | "mcp_hub.reset"
        | "mcp_hub.set_global"
        | "owner.profile.update"
        | "metadata.set"
        | "admin.dlq.requeue"
        | "admin.dlq.purge" => {
            Box::pin(dispatch_routed_command(
                state,
                request_id,
                op_caller,
                call_id.clone(),
                expected_digest.clone(),
                method.as_str(),
                req.params,
            ))
            .await
        }
        "permissions.autoApprove.set" | "notification.mark_read" => {
            let res = if method == "permissions.autoApprove.set" {
                crate::daemon::local_gaps::handle_auto_approve_set(state, &op_caller, &req.params)
                    .await
            } else {
                crate::daemon::local_gaps::handle_notification_mark_read(
                    state,
                    &op_caller,
                    &req.params,
                )
                .await
            };
            match res {
                Ok(val) => {
                    let outcome = json!({
                        "ok": true,
                        "callId": call_id,
                        "status": "done",
                        "result": val,
                    });
                    state.operator_proofs.record_command_outcome(
                        call_id,
                        expected_digest,
                        outcome.clone(),
                    );
                    DaemonIpcResponse::success(request_id, outcome)
                }
                Err(err) => {
                    let outcome = json!({
                        "ok": false,
                        "callId": call_id,
                        "status": "failed",
                        "code": err.code,
                        "message": err.message,
                    });
                    state
                        .operator_proofs
                        .record_command_outcome(call_id, expected_digest, outcome);
                    failure(request_id, err.code, err.message)
                }
            }
        }
        "settings.agentMemory.set"
        | "settings.agentMemory.setAgent"
        | "settings.agentMemory.deleteAgent" => {
            let local_method = format!("local.{method}");
            let op_ipc_caller = DaemonIpcCaller {
                name: Some(local_operator_display_name()),
                project: state.project.clone(),
                session_id: Some(LOCAL_OPERATOR_SESSION_ID.to_string()),
                agent_id: None,
                runtime_id: Some(LOCAL_OPERATOR_SESSION_ID.to_string()),
                client_key: None,
                kind: Kind::Human,
                locality: Default::default(),
                access: None,
                principal_id: None,
                tier: Tier::Admin,
                device_authority: None,
            };
            let resp = Box::pin(super::handle_local_agent_memory_query(
                state,
                request_id.clone(),
                Some(op_ipc_caller),
                &local_method,
                req.params,
            ))
            .await;
            match resp.error {
                None => {
                    let outcome = json!({
                        "ok": true,
                        "callId": call_id,
                        "status": "done",
                        "result": resp.result.unwrap_or(Value::Null),
                    });
                    state.operator_proofs.record_command_outcome(
                        call_id,
                        expected_digest,
                        outcome.clone(),
                    );
                    DaemonIpcResponse::success(request_id, outcome)
                }
                Some(err) => {
                    let outcome = json!({
                        "ok": false,
                        "callId": call_id,
                        "status": "failed",
                        "code": err.code,
                        "message": err.message,
                    });
                    state
                        .operator_proofs
                        .record_command_outcome(call_id, expected_digest, outcome);
                    failure(request_id, err.code, err.message)
                }
            }
        }
        m if crate::daemon::accounts_bridge::is_accounts_live_command_method(m) => {
            Box::pin(crate::daemon::accounts_bridge::handle_live_command(
                state,
                request_id,
                call_id.clone(),
                expected_digest.clone(),
                m,
                req.params,
            ))
            .await
        }
        _ => unreachable!("method validated above"),
    };

    // Persist terminal successful outcomes for commands whose underlying effect is already
    // keyed idempotently (`message.post`/`message.dm` via `messages.idempotency_key`,
    // `chat.prompt` via `command_intents.idempotency_key`) plus `agent.spawn`.
    // Note:
    // - `jobs.create` and `thread.new` persist `live_command_outcomes` atomically inside their
    //   creation SQLite transactions.
    // - `chat.send` NEVER persists its initial non-terminal `"checking"` reply; its background
    //   task persists the terminal `"done"` or `"rejected"` outcome once settled.
    if response.error.is_none()
        && matches!(
            method.as_str(),
            "agent.spawn" | "message.post" | "message.dm" | "chat.prompt"
        )
    {
        if let Some(outcome) = response.result.as_ref() {
            if outcome.get("ok").and_then(Value::as_bool) == Some(true)
                && outcome.get("status").and_then(Value::as_str) != Some("checking")
            {
                if let Ok(outcome_json) = serde_json::to_string(outcome) {
                    let resource_id = outcome
                        .get("result")
                        .and_then(|r| {
                            r.get("sessionId")
                                .or_else(|| r.get("messageId"))
                                .or_else(|| r.get("threadId"))
                                .or_else(|| r.get("commandId"))
                        })
                        .and_then(Value::as_str)
                        .map(str::to_string);
                    let _ = LiveCommandOutcomes::new(&state.store)
                        .upsert(&LiveCommandOutcomeRow {
                            call_id: persist_call_id,
                            method: method.clone(),
                            target_digest: persist_digest,
                            resource_id,
                            outcome_json,
                            created_at_ms: now(),
                        })
                        .await;
                }
            }
        }
    }

    response
}

/// The worker settles guarded renames in the durable command journal. A live event
/// can be lost, so read that receipt without issuing another mutation.
async fn guarded_rename_status(state: &AppState, call_id: &str) -> Result<Option<Value>, &'static str> {
    let _guard = state.store.lock_identity_write().await;
    let Some(row) = nexus_store::repos::CommandIntents::new(&state.store)
        .get(&format!("object:{call_id}"))
        .await
        .map_err(|_| "cannot read command receipt")?
    else {
        return Ok(None);
    };
    if row.kind != nexus_store::command_kinds::thread::RENAME
        || !crate::daemon::command_worker::is_local_operator(&row)
    {
        return Ok(None);
    }
    let Some(boot) = row.caller_validated_boot_epoch else { return Ok(None) };
    let params: Value = serde_json::from_str(&row.request_json).map_err(|_| "invalid rename receipt")?;
    let Some(target) = params["expectedThreadId"].as_str().filter(|id| !id.trim().is_empty()) else {
        return Ok(None);
    };
    let mut outcome = json!({"callId":call_id, "target":target, "generation":boot});
    let status = match row.status.as_str() {
        "pending" | "claimed" => "running",
        "done" => {
            outcome["result"] = Value::Null;
            "done"
        }
        "error" => {
            let error: Value = serde_json::from_str(row.error_json.as_deref().unwrap_or_default())
                .map_err(|_| "invalid rename refusal")?;
            outcome["message"] = error["message"].clone();
            outcome["error"] = error;
            "refused"
        }
        _ => return Err("unknown rename status"),
    };
    outcome["ok"] = json!(status != "refused");
    outcome["status"] = json!(status);
    Ok(Some(outcome))
}

/// Signed lookup of a live or durable command, including receipts from prior boots.
pub(super) async fn handle_live_command_status(
    state: &AppState,
    request_id: String,
    caller: Option<DaemonIpcCaller>,
    provenance: &PeerProvenance,
    probe: &dyn ProcessProvenanceProbe,
    params: Value,
    boot_secrets: Option<&DaemonIpcBootSecrets>,
) -> DaemonIpcResponse {
    if let Some(reason) = denied_operator(state, caller.as_ref(), provenance, probe, "live.command.status").await {
        return failure(request_id, codes::FORBIDDEN, reason);
    }
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    struct StatusParams {
        call_id: String,
        operator_proof: Option<Value>,
    }
    let req: StatusParams = match serde_json::from_value(params) {
        Ok(r) => r,
        Err(err) => {
            return failure(
                request_id,
                codes::INVALID_PARAMS,
                format!("invalid live.command.status params: {err}"),
            );
        }
    };
    let call_id = req.call_id.trim().to_string();
    if call_id.is_empty() {
        return failure(request_id, codes::INVALID_PARAMS, "callId is required");
    }
    if let Err(err) = verified_proof(state, boot_secrets, req.operator_proof.as_ref(),
        "live.command.status", &json!({"callId":call_id})) {
        return proof_failure(request_id, err);
    }

    if let Some(outcome) = state.operator_proofs.lookup_command_outcome(&call_id) {
        return DaemonIpcResponse::success(
            request_id,
            json!({
                "ok": true,
                "callId": call_id,
                "found": true,
                "outcome": outcome,
            }),
        );
    }

    if let Ok(Some(persisted)) = LiveCommandOutcomes::new(&state.store).get(&call_id).await {
        if let Some(outcome) = reconcile_persisted_outcome(state, &persisted, false).await {
            return DaemonIpcResponse::success(
                request_id,
                json!({
                    "ok": true,
                    "callId": call_id,
                    "found": true,
                    "outcome": outcome,
                }),
            );
        }
    }

    if state.operator_proofs.is_command_in_flight(&call_id) {
        return DaemonIpcResponse::success(
            request_id,
            json!({
                "ok": true,
                "callId": call_id,
                "found": true,
                "outcome": {
                    "ok": true,
                    "callId": call_id,
                    "status": "running",
                },
            }),
        );
    }

    // Reconcile committed operator sends or durable prompt intents if the daemon crashed after
    // committing the effect and before persisting a `live_command_outcomes` row.
    if let Some(outcome) = reconcile_unrecorded_committed_outcome(state, &call_id).await {
        return DaemonIpcResponse::success(
            request_id,
            json!({
                "ok": true,
                "callId": call_id,
                "found": true,
                "outcome": outcome,
            }),
        );
    }

    match guarded_rename_status(state, &call_id).await {
        Ok(outcome) => DaemonIpcResponse::success(
            request_id,
            json!({"ok":true, "callId":call_id, "found":outcome.is_some(), "outcome":outcome}),
        ),
        Err(reason) => failure(request_id, codes::INTERNAL_ERROR, reason),
    }
}

/// `questions.pending`: operator-only snapshot of open permission and elicitation requests
/// currently held by the daemon's hook decision broker (optional `sessionId` filter).
pub(super) async fn handle_pending_questions(
    state: &AppState,
    request_id: String,
    caller: Option<DaemonIpcCaller>,
    params: Value,
) -> DaemonIpcResponse {
    if caller.as_ref().is_some_and(|c| c.kind == Kind::Agent) {
        return failure(
            request_id,
            codes::FORBIDDEN,
            "agent_forbidden: agents cannot query questions.pending",
        );
    }
    let session_id = params
        .get("sessionId")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let mut items: Vec<Value> = match state
        .hook_decisions
        .as_ref()
        .or_else(|| state.shared_hook_decisions.get())
    {
        Some(broker) => {
            let pending = match session_id {
                Some(sid) => broker.open_pending_for_session(sid),
                None => broker.open_pending_all(),
            };
            pending
                .into_iter()
                .filter_map(|item| serde_json::to_value(item).ok())
                .collect()
        }
        None => Vec::new(),
    };
    if session_id.is_none() {
        if let Ok(proposals) = nexus_store::repos::scheduled_jobs::ScheduledJobs::new(&state.store)
            .list_pending_proposals()
            .await
        {
            for job in proposals {
                items.push(json!({
                    "requestId": format!("job_proposal:{}", job.id),
                    "kind": "job_proposal",
                    "promptKind": "job_proposal",
                    "jobId": job.id,
                    "jobKind": job.kind,
                    "title": format!("Approve proposed {} job: {}", job.kind, job.name),
                    "summary": job.name,
                    "program": job.program,
                    "args": job.args,
                    "cwd": job.cwd,
                    "target": job.target,
                    "proposedBy": job.proposed_by_actor_id,
                    "createdAtMs": job.created_at_ms,
                }));
            }
        }
    }
    DaemonIpcResponse::success(
        request_id,
        json!({
            "ok": true,
            "items": items,
        }),
    )
}

/// Normalize `chat.prompt` params into a canonical `PromptRequest` and route directly through
/// Nexus's operator session prompt spine (`route_prompt`).
async fn dispatch_chat_prompt(
    state: &AppState,
    request_id: String,
    op_caller: Caller,
    call_id: String,
    target_digest: String,
    params: Value,
) -> DaemonIpcResponse {
    let mut prompt_params = match params {
        Value::Object(map) => map,
        _ => {
            return failure(
                request_id,
                codes::INVALID_PARAMS,
                "chat.prompt params must be a JSON object",
            );
        }
    };
    if !prompt_params.contains_key("text") {
        if let Some(msg) = prompt_params.remove("message") {
            prompt_params.insert("text".to_string(), msg);
        }
    }
    let text_ok = prompt_params
        .get("text")
        .and_then(Value::as_str)
        .map(str::trim)
        .is_some_and(|s| !s.is_empty());
    if !text_ok {
        return failure(
            request_id,
            codes::INVALID_PARAMS,
            "chat.prompt requires non-empty text",
        );
    }
    let removed_session_id = prompt_params.remove("sessionId");
    let lookup_sid = prompt_params
        .get("expectedSessionId")
        .and_then(Value::as_str)
        .or_else(|| removed_session_id.as_ref().and_then(Value::as_str))
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let needs_name = prompt_params
        .get("name")
        .and_then(Value::as_str)
        .map(str::trim)
        .is_none_or(str::is_empty);
    let needs_agent_id = prompt_params
        .get("agentId")
        .and_then(Value::as_str)
        .map(str::trim)
        .is_none_or(str::is_empty);
    if (needs_name || needs_agent_id) && lookup_sid.is_some() {
        if let Some(sid) = lookup_sid.as_deref() {
            if let Ok(Some(row)) = nexus_store::repos::Sessions::new(&state.store)
                .find_by_session_id(&SessionId(sid.to_string()))
                .await
            {
                if needs_name {
                    if let Some(name) = row.name.filter(|n| !n.trim().is_empty()) {
                        prompt_params.insert("name".to_string(), Value::String(name));
                    }
                }
                if needs_agent_id {
                    if let Some(agent_id) = row.agent_id.filter(|a| !a.trim().is_empty()) {
                        prompt_params.insert("agentId".to_string(), Value::String(agent_id));
                    }
                }
            }
        }
    }
    if let Some(sid_val) = removed_session_id {
        prompt_params
            .entry("expectedSessionId".to_string())
            .or_insert(sid_val);
    }
    let has_target = prompt_params
        .get("name")
        .and_then(Value::as_str)
        .map(str::trim)
        .is_some_and(|s| !s.is_empty())
        || prompt_params
            .get("agentId")
            .and_then(Value::as_str)
            .map(str::trim)
            .is_some_and(|s| !s.is_empty());
    if !has_target {
        return failure(
            request_id,
            codes::INVALID_PARAMS,
            "chat.prompt requires sessionId, agentId, or name",
        );
    }
    prompt_params
        .entry("clientMessageId".to_string())
        .or_insert_with(|| Value::String(call_id.clone()));

    // Route through the canonical durable `harness.prompt` command queue so headless ACP
    // prompts use `submit_prompt_for_acceptance` (real-time live chunk streaming, never blocking
    // the IPC socket or buffering until turn end) and headed prompts get full queue/delivery
    // tracking and `chat.stop` cancellation.
    match super::enqueue_local_operator_harness_prompt(
        state,
        &op_caller,
        &call_id,
        Value::Object(prompt_params),
    )
    .await
    {
        Ok(receipt) => {
            let outcome = json!({
                "ok": true,
                "callId": call_id,
                "status": "done",
                "result": receipt,
            });
            state
                .operator_proofs
                .record_command_outcome(call_id, target_digest, outcome.clone());
            DaemonIpcResponse::success(request_id, outcome)
        }
        Err(err) => {
            let outcome = json!({
                "ok": false,
                "callId": call_id,
                "status": "failed",
                "code": err.code,
                "message": err.message,
            });
            state
                .operator_proofs
                .record_command_outcome(call_id, target_digest, outcome);
            failure(request_id, err.code, err.message)
        }
    }
}

/// Normalize `chat.compact` params into a canonical `CompactRequest` and route through `compact`.
async fn dispatch_chat_compact(
    state: &AppState,
    request_id: String,
    op_caller: Caller,
    call_id: String,
    target_digest: String,
    params: Value,
) -> DaemonIpcResponse {
    let mut compact_params = match params {
        Value::Object(map) => map,
        _ => {
            return failure(
                request_id,
                codes::INVALID_PARAMS,
                "chat.compact params must be a JSON object",
            );
        }
    };
    let removed_session_id = compact_params.remove("sessionId");
    let lookup_sid = compact_params
        .get("expectedSessionId")
        .and_then(Value::as_str)
        .or_else(|| removed_session_id.as_ref().and_then(Value::as_str))
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let needs_name = compact_params
        .get("name")
        .and_then(Value::as_str)
        .map(str::trim)
        .is_none_or(str::is_empty);
    let needs_agent_id = compact_params
        .get("agentId")
        .and_then(Value::as_str)
        .map(str::trim)
        .is_none_or(str::is_empty);
    if (needs_name || needs_agent_id) && lookup_sid.is_some() {
        if let Some(sid) = lookup_sid.as_deref() {
            if let Ok(Some(row)) = nexus_store::repos::Sessions::new(&state.store)
                .find_by_session_id(&SessionId(sid.to_string()))
                .await
            {
                if needs_name {
                    if let Some(name) = row.name.filter(|n| !n.trim().is_empty()) {
                        compact_params.insert("name".to_string(), Value::String(name));
                    }
                }
                if needs_agent_id {
                    if let Some(agent_id) = row.agent_id.filter(|a| !a.trim().is_empty()) {
                        compact_params.insert("agentId".to_string(), Value::String(agent_id));
                    }
                }
            }
        }
    }
    if let Some(sid_val) = removed_session_id {
        compact_params
            .entry("expectedSessionId".to_string())
            .or_insert(sid_val);
    }
    compact_params
        .entry("clientMessageId".to_string())
        .or_insert_with(|| Value::String(call_id.clone()));

    dispatch_routed_command(
        state,
        request_id,
        op_caller,
        call_id,
        target_digest,
        "compact",
        Value::Object(compact_params),
    )
    .await
}

/// Normalize `chat.send` params into a canonical `send` RPC request (with `idempotencyKey = callId`
/// so retries never double-send), return `"checking"` immediately, and run `before_send` hooks +
/// delivery asynchronously.
async fn dispatch_chat_send(
    state: &AppState,
    request_id: String,
    op_caller: Caller,
    call_id: String,
    target_digest: String,
    params: Value,
) -> DaemonIpcResponse {
    let send_params = match normalize_chat_send_params(&call_id, params) {
        Ok(p) => p,
        Err(msg) => return failure(request_id, codes::INVALID_PARAMS, msg),
    };
    let effective_idem_key = send_params
        .get("idempotencyKey")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(&call_id)
        .to_string();

    let checking = json!({
        "ok": true,
        "callId": call_id,
        "status": "checking",
        "message": "being checked",
    });
    let persisted_checking = json!({
        "ok": true,
        "callId": call_id,
        "status": "checking",
        "message": "being checked",
        "idempotencyKey": effective_idem_key,
    });
    if let Ok(checking_json) = serde_json::to_string(&persisted_checking) {
        let _ = LiveCommandOutcomes::new(&state.store)
            .record_if_absent(&LiveCommandOutcomeRow {
                call_id: call_id.clone(),
                method: "chat.send".to_string(),
                target_digest: target_digest.clone(),
                resource_id: Some(effective_idem_key),
                outcome_json: checking_json,
                created_at_ms: now(),
            })
            .await;
    }
    state.operator_proofs.record_command_outcome(
        call_id.clone(),
        target_digest.clone(),
        checking.clone(),
    );

    let state_bg = state.clone();
    let call_id_bg = call_id.clone();
    tokio::spawn(async move {
        let provenance = nexus_contracts::VerifiedMessageProvenance {
            kind: Some(Kind::Human),
            via: Some("live.command".to_string()),
            node: None,
            plugin: None,
        };
        let resp = route_request_with_provenance(
            &state_bg,
            Some(op_caller),
            Request {
                jsonrpc: JSONRPC_VERSION.to_string(),
                id: None,
                method: "send".to_string(),
                params: Some(send_params),
            },
            None,
            provenance,
        )
        .await;
        let outcome = match resp.error {
            None => json!({
                "ok": true,
                "callId": call_id_bg,
                "status": "done",
                "result": resp.result.unwrap_or(Value::Null),
            }),
            Some(err) => json!({
                "ok": false,
                "callId": call_id_bg,
                "status": "rejected",
                "code": err.code,
                "message": err.message,
            }),
        };
        let resource_id = outcome
            .get("result")
            .and_then(|r| r.get("messageId"))
            .and_then(Value::as_str)
            .map(str::to_string);
        if let Ok(outcome_json) = serde_json::to_string(&outcome) {
            let _ = LiveCommandOutcomes::new(&state_bg.store)
                .upsert(&LiveCommandOutcomeRow {
                    call_id: call_id_bg.clone(),
                    method: "chat.send".to_string(),
                    target_digest: target_digest.clone(),
                    resource_id,
                    outcome_json,
                    created_at_ms: now(),
                })
                .await;
        }
        state_bg
            .operator_proofs
            .record_command_outcome(call_id_bg, target_digest, outcome);
    });

    DaemonIpcResponse::success(request_id, checking)
}

/// Resolve a persisted `live_command_outcomes` row, ensuring:
/// - split-store `thread.new` rows finish syncing `routing_threads` / `routing_thread_members`,
/// - non-terminal `"checking"` `chat.send` rows reconcile via `callId`, `metadata.liveCommandCallId`,
///   or the distinct `idempotencyKey` / `clientMessageId`, and
/// - non-terminal `"spawning"` `agent.spawn` rows reconcile against `sessions` / `agent_runtimes`.
fn is_unresolved_outcome(outcome: &Value) -> bool {
    matches!(
        outcome.get("status").and_then(Value::as_str),
        Some("syncing" | "spawning" | "checking")
    )
}

async fn reconcile_persisted_outcome(
    state: &AppState,
    persisted: &LiveCommandOutcomeRow,
    ignore_in_flight: bool,
) -> Option<Value> {
    let parsed = serde_json::from_str::<Value>(&persisted.outcome_json).ok()?;
    let status = parsed.get("status").and_then(Value::as_str);

    if persisted.method == "thread.new" {
        let mut sync_incomplete = false;
        if let Some(tid) = persisted.resource_id.as_deref() {
            match nexus_store::repos::Threads::new(&state.store)
                .sync_thread_to_split_routing(&ThreadId(tid.to_string()))
                .await
            {
                Ok(true) => {}
                Ok(false) => {
                    tracing::warn!(
                        call_id = %persisted.call_id,
                        thread_id = %tid,
                        "thread.new row missing during split routing sync; keeping syncing status"
                    );
                    sync_incomplete = true;
                }
                Err(err) => {
                    tracing::warn!(
                        call_id = %persisted.call_id,
                        thread_id = %tid,
                        error = %err,
                        "thread.new split routing sync failed during reconcile; keeping syncing status"
                    );
                    sync_incomplete = true;
                }
            }
        } else if status == Some("syncing") {
            sync_incomplete = true;
        }
        if status == Some("syncing") {
            if sync_incomplete {
                return Some(parsed);
            }
            let done = json!({
                "ok": true,
                "callId": persisted.call_id,
                "status": "done",
                "result": Value::Null,
            });
            if let Ok(done_json) = serde_json::to_string(&done) {
                let _ = LiveCommandOutcomes::new(&state.store)
                    .upsert(&LiveCommandOutcomeRow {
                        call_id: persisted.call_id.clone(),
                        method: persisted.method.clone(),
                        target_digest: persisted.target_digest.clone(),
                        resource_id: persisted.resource_id.clone(),
                        outcome_json: done_json,
                        created_at_ms: now(),
                    })
                    .await;
            }
            return Some(done);
        }
        return Some(parsed);
    }

    if persisted.method == "agent.spawn" && status == Some("spawning") {
        // Never delete or reconcile away an active same-boot spawn guard while the command is
        // still executing (`admin.spawn` can take seconds before registering the session).
        if !ignore_in_flight && state.operator_proofs.is_command_in_flight(&persisted.call_id) {
            return Some(parsed);
        }
        let repo = LiveCommandOutcomes::new(&state.store);
        if let Some(sid) = persisted.resource_id.as_deref() {
            let session_exists = match nexus_store::repos::Sessions::new(&state.store)
                .find_by_session_id(&SessionId(sid.to_string()))
                .await
            {
                Ok(found) => found.is_some(),
                Err(err) => {
                    tracing::warn!(
                        call_id = %persisted.call_id,
                        session_id = %sid,
                        error = %err,
                        "agent.spawn session lookup failed during reconcile; preserving spawning guard"
                    );
                    return Some(parsed);
                }
            };
            let runtime_exists = if session_exists {
                true
            } else {
                match nexus_store::repos::AgentRuntimes::new(&state.store)
                    .find_by_runtime_id(sid)
                    .await
                {
                    Ok(found) => found.is_some(),
                    Err(err) => {
                        tracing::warn!(
                            call_id = %persisted.call_id,
                            runtime_id = %sid,
                            error = %err,
                            "agent.spawn runtime lookup failed during reconcile; preserving spawning guard"
                        );
                        return Some(parsed);
                    }
                }
            };
            if session_exists || runtime_exists {
                let terminal = json!({
                    "ok": true,
                    "callId": persisted.call_id,
                    "status": "done",
                    "result": { "sessionId": sid },
                });
                if let Ok(outcome_json) = serde_json::to_string(&terminal) {
                    let _ = repo
                        .upsert(&LiveCommandOutcomeRow {
                            call_id: persisted.call_id.clone(),
                            method: persisted.method.clone(),
                            target_digest: persisted.target_digest.clone(),
                            resource_id: Some(sid.to_string()),
                            outcome_json,
                            created_at_ms: now(),
                        })
                        .await;
                }
                return Some(terminal);
            }
        }
        let _ = repo.delete(&persisted.call_id).await;
        return None;
    }

    if status != Some("checking") {
        return Some(parsed);
    }

    if !ignore_in_flight && state.operator_proofs.is_command_in_flight(&persisted.call_id) {
        return Some(parsed);
    }

    let repo = LiveCommandOutcomes::new(&state.store);
    let extra_key = parsed
        .get("idempotencyKey")
        .and_then(Value::as_str)
        .or(persisted.resource_id.as_deref());
    match repo
        .find_committed_operator_message_by_call_or_key(
            LOCAL_OPERATOR_SESSION_ID,
            &persisted.call_id,
            extra_key,
        )
        .await
    {
        Ok(Some(message_id)) => {
            let terminal = json!({
                "ok": true,
                "callId": persisted.call_id,
                "status": "done",
                "result": { "messageId": message_id },
            });
            if let Ok(outcome_json) = serde_json::to_string(&terminal) {
                let _ = repo
                    .upsert(&LiveCommandOutcomeRow {
                        call_id: persisted.call_id.clone(),
                        method: persisted.method.clone(),
                        target_digest: persisted.target_digest.clone(),
                        resource_id: Some(message_id),
                        outcome_json,
                        created_at_ms: now(),
                    })
                    .await;
            }
            Some(terminal)
        }
        Ok(None) => {
            // No committed message exists for this non-terminal "checking" row (crashed before send
            // committed): clear the stale row so status reports found=false and a retry can proceed.
            let _ = repo.delete(&persisted.call_id).await;
            None
        }
        Err(err) => {
            tracing::warn!(
                call_id = %persisted.call_id,
                error = %err,
                "chat.send message lookup failed during reconcile; preserving checking guard"
            );
            Some(parsed)
        }
    }
}

async fn dispatch_agent_spawn(
    state: &AppState,
    request_id: String,
    op_caller: Caller,
    call_id: String,
    target_digest: String,
    params: Value,
) -> DaemonIpcResponse {
    let reserved_session = nexus_common::new_session_id();
    let spawning_json = json!({
        "ok": true,
        "callId": call_id,
        "status": "spawning",
        "resourceId": reserved_session.0,
    })
    .to_string();
    let _ = LiveCommandOutcomes::new(&state.store)
        .record_if_absent(&LiveCommandOutcomeRow {
            call_id: call_id.clone(),
            method: "agent.spawn".to_string(),
            target_digest: target_digest.clone(),
            resource_id: Some(reserved_session.0.clone()),
            outcome_json: spawning_json,
            created_at_ms: now(),
        })
        .await;

    let ctx = LiveSpawnOutcomeCtx {
        call_id: call_id.clone(),
        target_digest: target_digest.clone(),
        reserved_session_id: std::sync::Mutex::new(Some(reserved_session.clone())),
    };
    let resp = LIVE_SPAWN_OUTCOME_CTX
        .scope(ctx, async {
            Box::pin(dispatch_routed_command_inner(
                state,
                request_id,
                op_caller,
                call_id.clone(),
                target_digest.clone(),
                "admin.spawn",
                params,
                false,
            ))
            .await
        })
        .await;

    if let Some(ref err) = resp.error {
        let session_state = nexus_store::repos::Sessions::new(&state.store)
            .find_by_session_id(&reserved_session)
            .await;
        let runtime_state = match &session_state {
            Ok(Some(_)) => Ok(None),
            Ok(None) => nexus_store::repos::AgentRuntimes::new(&state.store)
                .find_by_runtime_id(&reserved_session.0)
                .await,
            Err(_) => Ok(None),
        };
        // Only clear the spawning guard and cache terminal failure when BOTH lookups confirm
        // absence (`Ok(None)`). Preserve the guard and skip memory caching on lookup errors or
        // present rows so a committed spawn stays reconcilable on the same boot.
        match (&session_state, &runtime_state) {
            (Ok(None), Ok(None)) => {
                let _ = LiveCommandOutcomes::new(&state.store)
                    .delete(&call_id)
                    .await;
                let outcome = json!({
                    "ok": false,
                    "callId": call_id,
                    "status": "failed",
                    "code": err.code,
                    "message": err.message,
                });
                state
                    .operator_proofs
                    .record_command_outcome(call_id, target_digest, outcome);
            }
            (Err(lookup_err), _) => {
                tracing::warn!(
                    call_id = %call_id,
                    session_id = %reserved_session.0,
                    error = %lookup_err,
                    "agent.spawn session lookup failed on dispatch error; preserving spawning guard"
                );
            }
            (_, Err(lookup_err)) => {
                tracing::warn!(
                    call_id = %call_id,
                    runtime_id = %reserved_session.0,
                    error = %lookup_err,
                    "agent.spawn runtime lookup failed on dispatch error; preserving spawning guard"
                );
            }
            _ => {}
        }
    }

    resp
}

async fn reconcile_unrecorded_committed_outcome(
    state: &AppState,
    call_id: &str,
) -> Option<Value> {
    if let Ok(Some(message_id)) = LiveCommandOutcomes::new(&state.store)
        .find_committed_operator_message_by_idempotency_key(LOCAL_OPERATOR_SESSION_ID, call_id)
        .await
    {
        return Some(json!({
            "ok": true,
            "callId": call_id,
            "status": "done",
            "result": { "messageId": message_id },
        }));
    }
    if let Ok(Some(receipt)) = nexus_store::repos::CommandIntents::new(&state.store)
        .receipt(call_id)
        .await
    {
        return Some(json!({
            "ok": true,
            "callId": call_id,
            "status": "done",
            "result": {
                "commandId": receipt.command_id,
                "status": receipt.status,
                "createdAt": receipt.created_at,
                "revision": receipt.revision,
                "sessionId": receipt.session_id,
                "seq": receipt.seq,
            },
        }));
    }
    None
}

async fn dispatch_thread_new(
    state: &AppState,
    request_id: String,
    op_caller: Caller,
    call_id: String,
    target_digest: String,
    params: Value,
) -> DaemonIpcResponse {
    let req: nexus_contracts::CreateThreadRequest = match serde_json::from_value(params) {
        Ok(r) => r,
        Err(err) => {
            return failure(
                request_id,
                codes::INVALID_PARAMS,
                format!("invalid thread.new params: {err}"),
            );
        }
    };
    if req.name.trim().is_empty() {
        return failure(
            request_id,
            codes::INVALID_PARAMS,
            "thread.new requires a non-empty name",
        );
    }
    let thread_id = nexus_common::new_thread_id();
    let threads = nexus_store::repos::Threads::new(&state.store);
    match threads
        .create_with_live_command_outcome(
            &thread_id,
            &req.name,
            &op_caller.project,
            &op_caller.name,
            &req.members,
            &call_id,
            &target_digest,
        )
        .await
    {
        Ok(nexus_store::repos::threads::ThreadIdempotentCreate::Created) => {
            let members = threads.members(&thread_id).await.unwrap_or_default();
            let _ = nexus_store::repos::DeveloperEvents::new(&state.store)
                .append_action(
                    &format!("sys.thread.{}", req.name),
                    "thread.create",
                    Some(&op_caller.name),
                    Some(&req.name),
                    op_caller.agent_id.as_ref().map(|id| id.0.as_str()),
                    Some(op_caller.session.0.as_str()),
                    json!({
                        "thread": req.name.clone(),
                        "members": members.clone(),
                    }),
                    now(),
                )
                .await;
            if let Ok(Some(thread_row)) = threads.find_any_by_name(&req.name).await {
                if let Ok(effects) =
                    nexus_bus::service::thread_projection_effects(&state.store, &thread_row).await
                {
                    for effect in effects {
                        state.ws.project(effect).await;
                    }
                }
            }
            state
                .ws
                .emit(WsEvent::ThreadCreated {
                    thread: req.name.clone(),
                    members,
                })
                .await;
            Box::pin(
                crate::daemon::messaging_views::publish_thread_lifecycle_event_with_id(
                    state,
                    "created",
                    &req.name,
                    Some(thread_id.0.clone()),
                    None,
                    None,
                ),
            )
            .await;
            let outcome = json!({
                "ok": true,
                "callId": call_id,
                "status": "done",
                "result": Value::Null,
            });
            state
                .operator_proofs
                .record_command_outcome(call_id, target_digest, outcome.clone());
            DaemonIpcResponse::success(request_id, outcome)
        }
        Ok(nexus_store::repos::threads::ThreadIdempotentCreate::ExistingOutcome {
            target_digest: stored_digest,
            outcome_json,
        }) => {
            if stored_digest != target_digest {
                return proof_failure(request_id, OperatorProofError::TargetDigestMismatch);
            }
            let existing_parsed = serde_json::from_str::<Value>(&outcome_json).ok();
            let was_syncing = existing_parsed
                .as_ref()
                .and_then(|v| v.get("status"))
                .and_then(Value::as_str)
                == Some("syncing");
            let thread_row = match threads.find_any_by_name(&req.name).await {
                Ok(row) => row,
                Err(err) => {
                    if was_syncing {
                        return failure(
                            request_id,
                            codes::INTERNAL_ERROR,
                            format!("thread routing lookup failed; retry required: {err}"),
                        );
                    }
                    None
                }
            };
            let synced_thread_id = if let Some(row) = thread_row {
                match threads.sync_thread_to_split_routing(&row.thread_id).await {
                    Ok(true) => {}
                    Ok(false) if was_syncing => {
                        return failure(
                            request_id,
                            codes::INTERNAL_ERROR,
                            "thread row missing while finalizing routing sync; retry required",
                        );
                    }
                    Err(err) if was_syncing => {
                        return failure(
                            request_id,
                            codes::INTERNAL_ERROR,
                            format!("thread routing sync failed; retry required: {err}"),
                        );
                    }
                    Ok(false) | Err(_) => {}
                }
                Some(row.thread_id.0)
            } else if was_syncing {
                return failure(
                    request_id,
                    codes::INTERNAL_ERROR,
                    "thread row missing while finalizing routing sync; retry required",
                );
            } else {
                None
            };
            let parsed = existing_parsed
                .filter(|v| v.get("status").and_then(Value::as_str) != Some("syncing"))
                .unwrap_or_else(|| {
                    json!({
                        "ok": true,
                        "callId": call_id,
                        "status": "done",
                        "result": Value::Null,
                    })
                });
            if was_syncing {
                if let Ok(done_json) = serde_json::to_string(&parsed) {
                    let _ = LiveCommandOutcomes::new(&state.store)
                        .upsert(&LiveCommandOutcomeRow {
                            call_id: call_id.clone(),
                            method: "thread.new".to_string(),
                            target_digest: target_digest.clone(),
                            resource_id: synced_thread_id,
                            outcome_json: done_json,
                            created_at_ms: now(),
                        })
                        .await;
                }
            }
            state
                .operator_proofs
                .record_command_outcome(call_id, target_digest, parsed.clone());
            DaemonIpcResponse::success(request_id, parsed)
        }
        Err(err) => {
            let contract_err = err.to_contract_error();
            // Cache terminal "failed" ONLY when absence of a durable outcome row is confirmed
            // (`Ok(None)`). On `Ok(Some(_))` or lookup `Err(_)`, leave retries uncached so a
            // durable "syncing" row stays retryable on the same boot.
            let confirmed_absent = match LiveCommandOutcomes::new(&state.store).get(&call_id).await {
                Ok(None) => true,
                Ok(Some(_)) => false,
                Err(lookup_err) => {
                    tracing::warn!(
                        call_id = %call_id,
                        error = %lookup_err,
                        "thread.new outcome lookup failed on error path; skipping terminal failure cache"
                    );
                    false
                }
            };
            if confirmed_absent {
                let outcome = json!({
                    "ok": false,
                    "callId": call_id,
                    "status": "failed",
                    "code": contract_err.code,
                    "message": contract_err.message,
                });
                state
                    .operator_proofs
                    .record_command_outcome(call_id, target_digest, outcome);
            }
            failure(request_id, contract_err.code, contract_err.message)
        }
    }
}

fn normalize_chat_send_params(call_id: &str, params: Value) -> Result<Value, String> {
    let mut obj = match params {
        Value::Object(map) => map,
        _ => return Err("chat.send params must be a JSON object".to_string()),
    };
    // Already in `SendRequest` shape (`to` + `body`).
    if obj.contains_key("to") && obj.contains_key("body") {
        let fallback_idem = obj
            .get("clientMessageId")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(call_id)
            .to_string();
        obj.entry("idempotencyKey".to_string())
            .or_insert_with(|| Value::String(fallback_idem));
        let mut metadata = obj
            .get("metadata")
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default();
        metadata.insert(
            "liveCommandCallId".to_string(),
            Value::String(call_id.to_string()),
        );
        obj.insert("metadata".to_string(), Value::Object(metadata));
        return Ok(Value::Object(obj));
    }
    // Shorthand chat shape: `{ name | agentId | threadId, text, clientMessageId?, metadata? }`.
    let body = obj
        .get("body")
        .or_else(|| obj.get("text"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "chat.send requires non-empty text or body".to_string())?
        .to_string();

    let to = if let Some(thread_id) = obj.get("threadId").and_then(Value::as_str) {
        json!({ "verb": "post", "thread": thread_id })
    } else if let Some(agent_id) = obj.get("agentId").and_then(Value::as_str) {
        json!({ "verb": "dm", "agentId": agent_id })
    } else if let Some(name) = obj.get("name").and_then(Value::as_str) {
        json!({ "verb": "dm", "name": name })
    } else {
        return Err("chat.send requires 'to', 'threadId', 'agentId', or 'name'".to_string());
    };

    let mut metadata = obj
        .get("metadata")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    if let Some(cmid) = obj.get("clientMessageId").and_then(Value::as_str) {
        metadata.insert(
            "clientMessageId".to_string(),
            Value::String(cmid.to_string()),
        );
    }
    metadata.insert(
        "liveCommandCallId".to_string(),
        Value::String(call_id.to_string()),
    );

    let idem_key = obj
        .get("clientMessageId")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(call_id)
        .to_string();

    let mut out = serde_json::Map::new();
    out.insert("to".to_string(), to);
    out.insert("body".to_string(), Value::String(body));
    out.insert("idempotencyKey".to_string(), Value::String(idem_key));
    if !metadata.is_empty() {
        out.insert("metadata".to_string(), Value::Object(metadata));
    }
    Ok(Value::Object(out))
}

async fn dispatch_chat_stop(
    state: &AppState,
    request_id: String,
    op_caller: Caller,
    call_id: String,
    target_digest: String,
    params: Value,
) -> DaemonIpcResponse {
    let requested_turn_id = params
        .get("turnId")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let session_id = params
        .get("expectedSessionId")
        .or_else(|| params.get("sessionId"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    if let (Some(req_turn), Some(sid)) = (requested_turn_id.as_deref(), session_id.as_deref()) {
        let active_turn = state.core_events.active_turn_id_for_session(sid);
        if active_turn.as_deref() != Some(req_turn) {
            let (status, code, message) = if active_turn.is_none() {
                ("turn_ended", "already_ended", "Turn already ended")
            } else {
                (
                    "turn_mismatch",
                    "turn_mismatch",
                    "Another turn is now active",
                )
            };
            let outcome = json!({
                "ok": false,
                "callId": call_id,
                "status": status,
                "code": code,
                "message": message,
                "requestedTurnId": req_turn,
                "activeTurnId": active_turn,
            });
            state
                .operator_proofs
                .record_command_outcome(call_id, target_digest, outcome.clone());
            return DaemonIpcResponse::success(request_id, outcome);
        }
    }

    // Normalize `{ sessionId, turnId, name?, agentId?, expectedSessionId?, clientMessageId? }`
    // into `InterruptRequest` (`name`, `expectedSessionId`, `agentId`, `clientMessageId`).
    let mut interrupt_params = match params {
        Value::Object(map) => map,
        _ => {
            return failure(
                request_id,
                codes::INVALID_PARAMS,
                "chat.stop params must be a JSON object",
            );
        }
    };
    interrupt_params.remove("turnId");
    let removed_session_id = interrupt_params.remove("sessionId");
    let needs_name = interrupt_params
        .get("name")
        .and_then(Value::as_str)
        .map(str::trim)
        .is_none_or(str::is_empty);
    let needs_agent_id = interrupt_params
        .get("agentId")
        .and_then(Value::as_str)
        .map(str::trim)
        .is_none_or(str::is_empty);
    if needs_name || needs_agent_id {
        if let Some(sid) = session_id.as_deref() {
            if let Ok(Some(row)) = nexus_store::repos::Sessions::new(&state.store)
                .find_by_session_id(&SessionId(sid.to_string()))
                .await
            {
                if needs_name {
                    if let Some(name) = row.name.filter(|n| !n.trim().is_empty()) {
                        interrupt_params.insert("name".to_string(), Value::String(name));
                    }
                }
                if needs_agent_id {
                    if let Some(agent_id) = row.agent_id.filter(|a| !a.trim().is_empty()) {
                        interrupt_params
                            .insert("agentId".to_string(), Value::String(agent_id));
                    }
                }
            }
        }
    }
    if let Some(sid_val) = removed_session_id {
        let has_agent_id = interrupt_params
            .get("agentId")
            .and_then(Value::as_str)
            .map(str::trim)
            .is_some_and(|s| !s.is_empty());
        if has_agent_id {
            interrupt_params
                .entry("expectedSessionId".to_string())
                .or_insert(sid_val);
        }
    }

    dispatch_routed_command(
        state,
        request_id,
        op_caller,
        call_id,
        target_digest,
        "interrupt",
        Value::Object(interrupt_params),
    )
    .await
}

async fn dispatch_jobs_create(
    state: &AppState,
    request_id: String,
    op_caller: Caller,
    call_id: String,
    target_digest: String,
    params: Value,
) -> DaemonIpcResponse {
    match crate::daemon::jobs::rpc_jobs_create_idempotent(
        state,
        &op_caller,
        &params,
        &call_id,
        &target_digest,
    )
    .await
    {
        Ok(crate::daemon::jobs::JobsCreateIdempotentOutcome::Created(created)) => {
            let outcome = json!({
                "ok": true,
                "callId": call_id,
                "status": "done",
                "result": { "job": created },
            });
            state
                .operator_proofs
                .record_command_outcome(call_id, target_digest, outcome.clone());
            DaemonIpcResponse::success(request_id, outcome)
        }
        Ok(crate::daemon::jobs::JobsCreateIdempotentOutcome::Existing(existing)) => {
            state
                .operator_proofs
                .record_command_outcome(call_id, target_digest, existing.clone());
            DaemonIpcResponse::success(request_id, existing)
        }
        Ok(crate::daemon::jobs::JobsCreateIdempotentOutcome::TargetDigestMismatch) => {
            proof_failure(request_id, OperatorProofError::TargetDigestMismatch)
        }
        Err(message) => {
            let outcome = json!({
                "ok": false,
                "callId": call_id,
                "status": "failed",
                "code": codes::INVALID_PARAMS,
                "message": message,
            });
            state
                .operator_proofs
                .record_command_outcome(call_id, target_digest, outcome);
            failure(request_id, codes::INVALID_PARAMS, message)
        }
    }
}

async fn dispatch_routed_command(
    state: &AppState,
    request_id: String,
    op_caller: Caller,
    call_id: String,
    target_digest: String,
    route_method: &str,
    params: Value,
) -> DaemonIpcResponse {
    dispatch_routed_command_inner(
        state,
        request_id,
        op_caller,
        call_id,
        target_digest,
        route_method,
        params,
        true,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn dispatch_routed_command_inner(
    state: &AppState,
    request_id: String,
    op_caller: Caller,
    call_id: String,
    target_digest: String,
    route_method: &str,
    params: Value,
    cache_error_outcome: bool,
) -> DaemonIpcResponse {
    let resp = Box::pin(route_request(
        state,
        Some(op_caller),
        Request {
            jsonrpc: JSONRPC_VERSION.to_string(),
            id: None,
            method: route_method.to_string(),
            params: Some(params),
        },
    ))
    .await;
    match resp.error {
        None => {
            let outcome = json!({
                "ok": true,
                "callId": call_id,
                "status": "done",
                "result": resp.result.unwrap_or(Value::Null),
            });
            state
                .operator_proofs
                .record_command_outcome(call_id, target_digest, outcome.clone());
            DaemonIpcResponse::success(request_id, outcome)
        }
        Some(err) => {
            if cache_error_outcome {
                let outcome = json!({
                    "ok": false,
                    "callId": call_id,
                    "status": "failed",
                    "code": err.code,
                    "message": err.message,
                });
                state
                    .operator_proofs
                    .record_command_outcome(call_id, target_digest, outcome);
            }
            failure(request_id, err.code, err.message)
        }
    }
}


async fn dispatch_question_answer(
    state: &AppState,
    request_id: String,
    call_id: String,
    target_digest: String,
    params: Value,
) -> DaemonIpcResponse {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    struct QuestionAnswerParams {
        session_id: String,
        request_id: String,
        payload: DecisionReplyPayload,
        #[serde(default)]
        reason: Option<String>,
    }
    let req: QuestionAnswerParams = match serde_json::from_value(params) {
        Ok(r) => r,
        Err(err) => {
            return failure(
                request_id,
                codes::INVALID_PARAMS,
                format!("invalid question.answer params: {err}"),
            );
        }
    };
    let Some(broker) = state.hook_decisions.as_ref() else {
        return failure(
            request_id,
            codes::INTERNAL_ERROR,
            "hook decision broker unavailable",
        );
    };
    let result = broker
        .respond_from_lens_with_reason(&req.session_id, &req.request_id, req.payload, req.reason)
        .await;
    match result {
        DecisionReplyResult::Settled(ok) => {
            let outcome = json!({
                "ok": true,
                "callId": call_id,
                "status": "done",
                "result": ok,
            });
            state
                .operator_proofs
                .record_command_outcome(call_id, target_digest, outcome.clone());
            DaemonIpcResponse::success(request_id, outcome)
        }
        DecisionReplyResult::AlreadySettled(already) => {
            let outcome = json!({
                "ok": false,
                "callId": call_id,
                "status": "already_settled",
                "result": already,
            });
            state
                .operator_proofs
                .record_command_outcome(call_id, target_digest, outcome.clone());
            DaemonIpcResponse::success(request_id, outcome)
        }
        DecisionReplyResult::Detached(detached) => {
            let outcome = json!({
                "ok": false,
                "callId": call_id,
                "status": "detached",
                "result": detached,
            });
            state
                .operator_proofs
                .record_command_outcome(call_id, target_digest, outcome.clone());
            DaemonIpcResponse::success(request_id, outcome)
        }
        DecisionReplyResult::PersistenceFailed {
            request_id: req_id,
            state: st,
            detail,
        } => {
            let msg = format!("persistence failed for {req_id} ({st}): {detail}");
            state.operator_proofs.record_command_outcome(
                call_id,
                target_digest,
                json!({ "ok": false, "status": "failed", "message": msg }),
            );
            failure(request_id, codes::INTERNAL_ERROR, msg)
        }
        DecisionReplyResult::NotFound => failure(
            request_id,
            codes::NOT_FOUND,
            format!("pending question '{}' not found", req.request_id),
        ),
        DecisionReplyResult::Invalid(msg) => failure(request_id, codes::INVALID_PARAMS, msg),
    }
}

async fn dispatch_agent_effort(
    state: &AppState,
    request_id: String,
    op_caller: Caller,
    call_id: String,
    target_digest: String,
    params: Value,
) -> DaemonIpcResponse {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    struct EffortParams {
        agent_id: String,
        expected_session_id: String,
        effort: String,
        #[serde(default)]
        config_id: Option<String>,
    }
    let req: EffortParams = match serde_json::from_value(params) {
        Ok(r) => r,
        Err(err) => {
            return failure(
                request_id,
                codes::INVALID_PARAMS,
                format!("invalid agent.effort params: {err}"),
            );
        }
    };
    let config_id = req
        .config_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("reasoning_effort");
    match state
        .acp_session_call(
            &op_caller,
            crate::daemon::services::acp_session::CallRequest {
                agent_id: req.agent_id,
                expected_session_id: req.expected_session_id.clone(),
                method: "session/set_config_option".to_string(),
                params: build_acp_set_config_option_params(
                    &req.expected_session_id,
                    config_id,
                    &req.effort,
                ),
            },
        )
        .await
    {
        Ok(res) => {
            let outcome = json!({
                "ok": true,
                "callId": call_id,
                "status": "done",
                "result": res,
            });
            state
                .operator_proofs
                .record_command_outcome(call_id, target_digest, outcome.clone());
            DaemonIpcResponse::success(request_id, outcome)
        }
        Err(err) => {
            let outcome = json!({
                "ok": false,
                "callId": call_id,
                "status": "failed",
                "code": err.code,
                "message": err.message,
            });
            state
                .operator_proofs
                .record_command_outcome(call_id, target_digest, outcome);
            failure(request_id, err.code, err.message)
        }
    }
}

async fn dispatch_message_send(
    state: &AppState,
    request_id: String,
    op_caller: Caller,
    call_id: String,
    target_digest: String,
    is_thread_post: bool,
    params: Value,
) -> DaemonIpcResponse {
    let mut obj = match params {
        Value::Object(map) => map,
        _ => {
            return failure(
                request_id,
                codes::INVALID_PARAMS,
                "message send params must be a JSON object",
            );
        }
    };
    let body = match obj
        .get("body")
        .or_else(|| obj.get("text"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(b) => b.to_string(),
        None => {
            return failure(
                request_id,
                codes::INVALID_PARAMS,
                "message send requires non-empty body",
            );
        }
    };
    let to = if is_thread_post {
        let Some(thread) = obj
            .get("thread")
            .or_else(|| obj.get("threadId"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            return failure(
                request_id,
                codes::INVALID_PARAMS,
                "message.post requires non-empty thread",
            );
        };
        json!({ "verb": "post", "thread": thread })
    } else {
        let name = obj
            .get("name")
            .or_else(|| obj.get("to"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let agent_id = obj
            .get("agentId")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        if name.is_none() && agent_id.is_none() {
            return failure(
                request_id,
                codes::INVALID_PARAMS,
                "message.dm requires name or agentId",
            );
        }
        let mut dm_to = serde_json::Map::new();
        dm_to.insert("verb".into(), Value::String("dm".into()));
        if let Some(n) = name {
            dm_to.insert("name".into(), Value::String(n));
        }
        if let Some(aid) = agent_id {
            dm_to.insert("agentId".into(), Value::String(aid));
        }
        Value::Object(dm_to)
    };

    let mut metadata = obj
        .remove("metadata")
        .and_then(|v| v.as_object().cloned())
        .unwrap_or_default();
    if let Some(cmid) = obj
        .get("clientMessageId")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        metadata.insert("clientMessageId".into(), Value::String(cmid.to_string()));
    }
    let idem_key = obj
        .get("idempotencyKey")
        .or_else(|| obj.get("clientMessageId"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(&call_id)
        .to_string();

    let mut send_req = serde_json::Map::new();
    send_req.insert("to".into(), to);
    send_req.insert("body".into(), Value::String(body));
    send_req.insert("idempotencyKey".into(), Value::String(idem_key));
    if let Some(summary) = obj.remove("summary").filter(|v| !v.is_null()) {
        send_req.insert("summary".into(), summary);
    }
    if let Some(mention) = obj.remove("mention").filter(|v| !v.is_null()) {
        send_req.insert("mention".into(), mention);
    }
    if let Some(auto_reply) = obj.remove("autoReply").filter(|v| !v.is_null()) {
        send_req.insert("autoReply".into(), auto_reply);
    }
    if let Some(expected_tid) = obj.remove("expectedThreadId").filter(|v| !v.is_null()) {
        send_req.insert("expectedThreadId".into(), expected_tid);
    }
    if !metadata.is_empty() {
        send_req.insert("metadata".into(), Value::Object(metadata));
    }

    let provenance = nexus_contracts::VerifiedMessageProvenance {
        kind: Some(Kind::Human),
        via: Some("live.command".to_string()),
        node: None,
        plugin: None,
    };
    let resp = Box::pin(route_request_with_provenance(
        state,
        Some(op_caller),
        Request {
            jsonrpc: JSONRPC_VERSION.to_string(),
            id: None,
            method: "send".to_string(),
            params: Some(Value::Object(send_req)),
        },
        None,
        provenance,
    ))
    .await;
    match resp.error {
        None => {
            let outcome = json!({
                "ok": true,
                "callId": call_id,
                "status": "done",
                "result": resp.result.unwrap_or(Value::Null),
            });
            state
                .operator_proofs
                .record_command_outcome(call_id, target_digest, outcome.clone());
            DaemonIpcResponse::success(request_id, outcome)
        }
        Some(err) => {
            let outcome = json!({
                "ok": false,
                "callId": call_id,
                "status": "failed",
                "code": err.code,
                "message": err.message,
            });
            state
                .operator_proofs
                .record_command_outcome(call_id, target_digest, outcome);
            failure(request_id, err.code, err.message)
        }
    }
}

async fn dispatch_thread_metadata_set(
    state: &AppState,
    request_id: String,
    op_caller: Caller,
    call_id: String,
    target_digest: String,
    params: Value,
) -> DaemonIpcResponse {
    let mut obj = match params {
        Value::Object(map) => map,
        _ => {
            return failure(
                request_id,
                codes::INVALID_PARAMS,
                "thread.metadata.set params must be a JSON object",
            );
        }
    };
    let thread_id_sel = obj
        .get("threadId")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let name_sel = obj
        .get("name")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let untyped_id_sel = obj
        .get("id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let selector_count = usize::from(thread_id_sel.is_some())
        + usize::from(name_sel.is_some())
        + usize::from(untyped_id_sel.is_some());
    if selector_count == 0 {
        return failure(
            request_id,
            codes::INVALID_PARAMS,
            "thread.metadata.set requires name or threadId",
        );
    }
    if selector_count > 1 {
        return failure(
            request_id,
            codes::INVALID_PARAMS,
            "thread.metadata.set accepts only one thread selector (threadId, name, or id)",
        );
    }
    let (id, id_kind) = if let Some(tid) = thread_id_sel {
        (tid, Some("id"))
    } else if let Some(name) = name_sel {
        (name, Some("name"))
    } else {
        (untyped_id_sel.unwrap(), None)
    };
    let Some(metadata) = obj.remove("metadata") else {
        return failure(
            request_id,
            codes::INVALID_PARAMS,
            "thread.metadata.set requires metadata",
        );
    };
    let mut meta_req = serde_json::Map::new();
    meta_req.insert("entity".into(), Value::String("thread".into()));
    meta_req.insert("id".into(), Value::String(id));
    if let Some(kind) = id_kind {
        meta_req.insert("idKind".into(), Value::String(kind.into()));
    }
    meta_req.insert("metadata".into(), metadata);
    if let Some(rev) = obj.remove("expectedRevision").filter(|v| !v.is_null()) {
        meta_req.insert("expectedRevision".into(), rev);
    }
    if let Some(rep) = obj.remove("replace").filter(|v| !v.is_null()) {
        meta_req.insert("replace".into(), rep);
    }
    dispatch_routed_command(
        state,
        request_id,
        op_caller,
        call_id,
        target_digest,
        "metadata.set",
        Value::Object(meta_req),
    )
    .await
}

async fn dispatch_unread_seen(
    state: &AppState,
    request_id: String,
    op_caller: Caller,
    call_id: String,
    target_digest: String,
    params: Value,
) -> DaemonIpcResponse {
    match crate::daemon::messaging_views::handle_unread_seen(state, &op_caller, params).await {
        Ok(res) => {
            let outcome = json!({
                "ok": true,
                "callId": call_id,
                "status": "done",
                "result": res,
            });
            state
                .operator_proofs
                .record_command_outcome(call_id, target_digest, outcome.clone());
            DaemonIpcResponse::success(request_id, outcome)
        }
        Err(err) => {
            let outcome = json!({
                "ok": false,
                "callId": call_id,
                "status": "failed",
                "code": err.code,
                "message": err.message,
            });
            state
                .operator_proofs
                .record_command_outcome(call_id, target_digest, outcome);
            failure(request_id, err.code, err.message)
        }
    }
}

/// Reversible operator stop: routes to `"stop"` (`stop_agent_session`), preserving identity and
/// `AgentAccessGrants` while cancelling pre-send hooks and expiring pending deliveries.
async fn dispatch_agent_stop(
    state: &AppState,
    request_id: String,
    op_caller: Caller,
    call_id: String,
    target_digest: String,
    params: Value,
) -> DaemonIpcResponse {
    let obj = match params.as_object() {
        Some(m) => m,
        None => {
            return failure(
                request_id,
                codes::INVALID_PARAMS,
                "agent.stop params must be a JSON object",
            );
        }
    };
    let explicit_sid = obj
        .get("sessionId")
        .or_else(|| obj.get("expectedSessionId"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let resolved_sid = if let Some(sid) = explicit_sid {
        Some(sid)
    } else if let Some(aid) = obj
        .get("agentId")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        nexus_store::repos::AgentRuntimes::new(&state.store)
            .active_for_agent(aid)
            .await
            .ok()
            .flatten()
            .map(|rt| rt.runtime_id)
    } else if let Some(name) = obj
        .get("name")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        nexus_store::repos::Sessions::new(&state.store)
            .find_by_name(&state.project, name)
            .await
            .ok()
            .flatten()
            .map(|row| row.session_id.0)
    } else {
        None
    };

    let Some(session_id) = resolved_sid else {
        return failure(
            request_id,
            codes::NOT_FOUND,
            "agent.stop requires sessionId or an active agentId/name",
        );
    };

    Box::pin(dispatch_routed_command(
        state,
        request_id,
        op_caller,
        call_id,
        target_digest,
        "stop",
        json!({ "sessionId": session_id }),
    ))
    .await
}

/// Permanent agent deletion: requires explicit human confirmation (`confirm: true` and
/// `confirmName` matching the target agent `name`) bound inside the signed `operatorProof`.
async fn dispatch_agent_delete(
    state: &AppState,
    request_id: String,
    op_caller: Caller,
    call_id: String,
    target_digest: String,
    params: Value,
) -> DaemonIpcResponse {
    let mut obj = match params {
        Value::Object(m) => m,
        _ => {
            return failure(
                request_id,
                codes::INVALID_PARAMS,
                "agent.delete params must be a JSON object",
            );
        }
    };
    let confirmed = obj
        .remove("confirm")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let confirm_name = obj
        .remove("confirmName")
        .and_then(|v| v.as_str().map(|s| s.trim().to_string()))
        .unwrap_or_default();
    let target_name = obj
        .get("name")
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or("");

    if !confirmed || confirm_name.is_empty() || target_name.is_empty() || confirm_name != target_name
    {
        return failure(
            request_id,
            codes::FORBIDDEN,
            "confirmation_required: agent.delete requires confirm=true and confirmName matching name",
        );
    }

    Box::pin(dispatch_routed_command(
        state,
        request_id,
        op_caller,
        call_id,
        target_digest,
        "admin.delete",
        Value::Object(obj),
    ))
    .await
}

/// Switch model (and optional effort) for BOTH headless ACP sessions (via
/// `acp_session_call("session/set_config_option")`) and headed PTY sessions (via `"model"`).
async fn dispatch_agent_model(
    state: &AppState,
    request_id: String,
    op_caller: Caller,
    call_id: String,
    target_digest: String,
    params: Value,
) -> DaemonIpcResponse {
    let mut obj = match params {
        Value::Object(m) => m,
        _ => {
            return failure(
                request_id,
                codes::INVALID_PARAMS,
                "agent.model params must be a JSON object",
            );
        }
    };
    let model_id = match obj
        .get("modelId")
        .or_else(|| obj.get("model"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
    {
        Some(m) => m,
        None => {
            return failure(
                request_id,
                codes::INVALID_PARAMS,
                "agent.model requires non-empty model or modelId",
            );
        }
    };
    let explicit_config_id = obj
        .get("configId")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let effort = obj
        .get("effort")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let agent_id_in = obj
        .get("agentId")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let session_id_in = obj
        .get("expectedSessionId")
        .or_else(|| obj.get("sessionId"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let name_in = obj
        .get("name")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    // Resolve session row to determine transport (ACP vs headed PTY).
    let session_row = if let Some(ref sid) = session_id_in {
        nexus_store::repos::Sessions::new(&state.store)
            .find_by_session_id(&SessionId(sid.clone()))
            .await
            .ok()
            .flatten()
    } else if let Some(ref name) = name_in {
        nexus_store::repos::Sessions::new(&state.store)
            .find_by_name(&state.project, name)
            .await
            .ok()
            .flatten()
    } else {
        None
    };

    let is_acp = explicit_config_id.is_some()
        || session_row
            .as_ref()
            .and_then(|r| r.transport.as_deref())
            .is_some_and(|t| t == "acp");

    if is_acp {
        let Some(agent_id) = agent_id_in
            .or_else(|| session_row.as_ref().and_then(|r| r.agent_id.clone()))
            .filter(|s| !s.trim().is_empty())
        else {
            return failure(
                request_id,
                codes::INVALID_PARAMS,
                "agent.model for ACP session requires agentId",
            );
        };
        let Some(expected_session_id) = session_id_in
            .or_else(|| session_row.as_ref().map(|r| r.session_id.0.clone()))
            .filter(|s| !s.trim().is_empty())
        else {
            return failure(
                request_id,
                codes::INVALID_PARAMS,
                "agent.model for ACP session requires expectedSessionId",
            );
        };
        let config_id = explicit_config_id.unwrap_or_else(|| "model".to_string());
        match state
            .acp_session_call(
                &op_caller,
                crate::daemon::services::acp_session::CallRequest {
                    agent_id: agent_id.clone(),
                    expected_session_id: expected_session_id.clone(),
                    method: "session/set_config_option".to_string(),
                    params: build_acp_set_config_option_params(
                        &expected_session_id,
                        &config_id,
                        &model_id,
                    ),
                },
            )
            .await
        {
            Ok(mut res) => {
                if let Some(eff) = effort {
                    let _ = state
                        .acp_session_call(
                            &op_caller,
                            crate::daemon::services::acp_session::CallRequest {
                                agent_id: agent_id.clone(),
                                expected_session_id: expected_session_id.clone(),
                                method: "session/set_config_option".to_string(),
                                params: build_acp_set_config_option_params(
                                    &expected_session_id,
                                    "reasoning_effort",
                                    &eff,
                                ),
                            },
                        )
                        .await;
                }
                if let Ok(catalog) = state
                    .acp_session_state(
                        &op_caller,
                        crate::daemon::services::acp_session::StateRequest {
                            agent_id,
                            expected_session_id,
                        },
                    )
                    .await
                {
                    if let Some(map) = res.as_object_mut() {
                        map.insert("catalog".to_string(), catalog);
                    } else {
                        res = json!({ "result": res, "catalog": catalog });
                    }
                }
                let outcome = json!({
                    "ok": true,
                    "callId": call_id,
                    "status": "done",
                    "result": res,
                });
                state
                    .operator_proofs
                    .record_command_outcome(call_id, target_digest, outcome.clone());
                DaemonIpcResponse::success(request_id, outcome)
            }
            Err(err) => {
                let outcome = json!({
                    "ok": false,
                    "callId": call_id,
                    "status": "failed",
                    "code": err.code,
                    "message": err.message,
                });
                state
                    .operator_proofs
                    .record_command_outcome(call_id, target_digest, outcome);
                failure(request_id, err.code, err.message)
            }
        }
    } else {
        obj.remove("configId");
        obj.remove("effort");
        obj.remove("model");
        obj.insert("modelId".to_string(), Value::String(model_id));
        if let Some(sid_val) = obj.remove("sessionId") {
            obj.entry("expectedSessionId".to_string())
                .or_insert(sid_val);
        }
        if !obj.contains_key("name") {
            if let Some(name) = session_row.and_then(|r| r.name) {
                obj.insert("name".to_string(), Value::String(name));
            }
        }
        dispatch_routed_command(
            state,
            request_id,
            op_caller,
            call_id,
            target_digest,
            "model",
            Value::Object(obj),
        )
        .await
    }
}

fn build_acp_set_config_option_params(session_id: &str, config_id: &str, value: &str) -> Value {
    json!({
        "sessionId": session_id,
        "configId": config_id,
        "value": value,
    })
}

#[cfg(test)]
mod acp_config_option_tests {
    use super::build_acp_set_config_option_params;
    use serde_json::json;

    #[test]
    fn set_config_option_params_includes_session_id() {
        assert_eq!(
            build_acp_set_config_option_params("s_public_123", "model", "gpt-5.4"),
            json!({
                "sessionId": "s_public_123",
                "configId": "model",
                "value": "gpt-5.4",
            })
        );
        assert_eq!(
            build_acp_set_config_option_params("s_public_123", "reasoning_effort", "high"),
            json!({
                "sessionId": "s_public_123",
                "configId": "reasoning_effort",
                "value": "high",
            })
        );
    }
}
