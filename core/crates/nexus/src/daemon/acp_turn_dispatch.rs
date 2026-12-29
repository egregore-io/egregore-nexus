//! Daemon-internal prompt and bus-batch dispatch over [`AcpSessionPort`].
//!
//! Routes prompts and bus deliveries through the single [`RoutedAcpSessionPort`] contract
//! (`initialize` -> `session/prompt` / `session/cancel`) instead of bypassing to raw PTY writes.
//! Owners without an ACP adapter return [`AcpPortError::Unsupported`] and are refused with no
//! fallback.

use std::sync::Arc;

use nexus_contracts::acp::AcpMessage;
use nexus_contracts::ids::{AgentId, SessionId};
use nexus_contracts::ports::{ContractError, EventSink, InjectError, InjectResult, PortResult};
use nexus_contracts::{
    AcpAttachment, AcpPortError, AcpSessionPort, AcpSessionTarget, BusPromptAdmission, Caller,
    Locality, OperatorPromptAdmission, SteerDelivery, SteerResponse, Tier, WsEvent,
};
use serde_json::{json, Value};

use crate::daemon::headed_acp::{COMPACT, RECEPTION, STOP};
use crate::daemon::pty_transport::{inject_harness_error, operator_prompt_error};

const INIT_ID: &str = "nexus-init";
const PROMPT_ID: &str = "nexus-prompt";
const STOP_ID: &str = "nexus-stop";
const COMPACT_ID: &str = "nexus-compact";
const PRIMARY_SESSION_ID: &str = "primary";

/// Structured error returned when dispatching a prompt through [`AcpSessionPort`].
#[derive(Debug)]
pub(crate) enum AcpDispatchError {
    /// Owner has no ACP adapter (fail closed, zero fallback).
    Unsupported,
    /// Attachment or transport failed before or during prompt delivery.
    Port(AcpPortError),
    /// The ACP session returned a JSON-RPC error for `session/prompt`.
    PromptFailed { reason: String },
}

impl AcpDispatchError {
    pub(crate) fn into_contract_error(self) -> ContractError {
        match self {
            Self::Unsupported => ContractError {
                code: nexus_contracts::codes::METHOD_NOT_FOUND,
                message: "session owner does not support ACP; raw PTY fallback is disabled".into(),
            },
            Self::Port(AcpPortError::Rpc(rpc)) => ContractError {
                code: rpc.code,
                message: rpc.message,
            },
            Self::Port(err) => ContractError {
                code: -32004,
                message: err.to_string(),
            },
            Self::PromptFailed { reason } => operator_prompt_error(reason),
        }
    }

    pub(crate) fn into_inject_error(self, recipient: &SessionId) -> InjectError {
        match self {
            Self::Unsupported => InjectError::Contract(self.into_contract_error()),
            Self::Port(AcpPortError::Rpc(rpc)) => inject_harness_error(recipient, rpc.message),
            Self::Port(err) => inject_harness_error(recipient, err.to_string()),
            Self::PromptFailed { reason } => inject_harness_error(recipient, reason),
        }
    }
}

fn daemon_internal_caller(recipient: &SessionId) -> Caller {
    Caller {
        agent_id: None,
        session: recipient.clone(),
        name: "nexus-daemon".into(),
        project: String::new(),
        tier: Tier::Admin,
        locality: Locality::Local,
        access: Some("operator".into()),
        principal_id: Some("daemon-internal".into()),
    }
}

fn primary_target(recipient: &SessionId, agent_id: Option<AgentId>) -> AcpSessionTarget {
    AcpSessionTarget {
        agent_id: agent_id.unwrap_or_else(|| AgentId(format!("a_{}", recipient.0))),
        runtime_id: recipient.clone(),
        session_id: recipient.clone(),
        conversation_id: Some(PRIMARY_SESSION_ID.into()),
    }
}

fn build_request(raw: Value) -> Result<AcpMessage, AcpDispatchError> {
    let serialized = serde_json::to_string(&raw).map_err(|e| AcpDispatchError::PromptFailed {
        reason: format!("failed to encode ACP request: {e}"),
    })?;
    AcpMessage::parse(1, &serialized).map_err(|e| AcpDispatchError::PromptFailed {
        reason: format!("invalid ACP request envelope: {e}"),
    })
}

fn extract_rpc_error_reason(error_obj: &Value) -> String {
    error_obj
        .get("data")
        .and_then(|d| d.get("reason"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .or_else(|| error_obj.get("message").and_then(Value::as_str))
        .unwrap_or("ACP prompt failed")
        .to_string()
}

fn is_response_for(val: &Value, expected_id: &str) -> bool {
    val.get("id").and_then(Value::as_str) == Some(expected_id)
        && (val.get("result").is_some() || val.get("error").is_some())
}

enum ReceptionEvent {
    TerminalReceived(OperatorPromptAdmission),
    ApiAccepted,
}

fn parse_reception(val: &Value) -> Option<ReceptionEvent> {
    if val.get("method").and_then(Value::as_str) != Some(RECEPTION) {
        return None;
    }
    let params = val.get("params")?;
    if params.get("requestId").and_then(Value::as_str) != Some(PROMPT_ID) {
        return None;
    }
    match params.get("stage").and_then(Value::as_str)? {
        "api_accepted" => Some(ReceptionEvent::ApiAccepted),
        "terminal_received" => {
            let admission = match params.get("admission").and_then(Value::as_str) {
                Some("native_queued") => OperatorPromptAdmission::NativeQueued,
                Some("written") => OperatorPromptAdmission::Written,
                _ => OperatorPromptAdmission::Submitted,
            };
            Some(ReceptionEvent::TerminalReceived(admission))
        }
        _ => None,
    }
}

async fn emit_once(accepted: &mut Option<(Arc<dyn EventSink>, WsEvent)>) {
    if let Some((events, event)) = accepted.take() {
        events.emit(event).await;
    }
}

async fn attach_and_initialize(
    port: &dyn AcpSessionPort,
    recipient: &SessionId,
    agent_id: Option<AgentId>,
) -> Result<AcpAttachment, AcpDispatchError> {
    let caller = daemon_internal_caller(recipient);
    let target = primary_target(recipient, agent_id);
    let mut attachment = match port.attach_acp(&caller, &target).await {
        Ok(att) => att,
        Err(AcpPortError::Unsupported) => return Err(AcpDispatchError::Unsupported),
        Err(err) => return Err(AcpDispatchError::Port(err)),
    };

    let init_req = build_request(json!({
        "jsonrpc": "2.0",
        "id": INIT_ID,
        "method": "initialize",
        "params": { "protocolVersion": 1 }
    }))?;
    if let Err(err) = attachment.sender().send(init_req).await {
        let _ = attachment.close().await;
        return Err(AcpDispatchError::Port(err));
    }

    loop {
        match attachment.recv().await {
            Ok(Some(inbound)) => {
                let val = inbound.message().value();
                if is_response_for(val, INIT_ID) {
                    if let Some(error_obj) = val.get("error") {
                        let reason = extract_rpc_error_reason(error_obj);
                        let _ = attachment.close().await;
                        return Err(AcpDispatchError::PromptFailed { reason });
                    }
                    return Ok(attachment);
                }
            }
            Ok(None) => {
                let _ = attachment.close().await;
                return Err(AcpDispatchError::Port(AcpPortError::Closed));
            }
            Err(err) => {
                let _ = attachment.close().await;
                return Err(AcpDispatchError::Port(err));
            }
        }
    }
}

async fn send_prompt_request(
    attachment: &mut AcpAttachment,
    text: &str,
    dispatch_kind: &str,
) -> Result<(), AcpDispatchError> {
    let req = build_request(json!({
        "jsonrpc": "2.0",
        "id": PROMPT_ID,
        "method": "session/prompt",
        "params": {
            "sessionId": PRIMARY_SESSION_ID,
            "prompt": [{ "type": "text", "text": text }],
            "_meta": { "nexus": { "dispatchKind": dispatch_kind } }
        }
    }))?;
    if let Err(err) = attachment.sender().send(req).await {
        return Err(AcpDispatchError::Port(err));
    }
    Ok(())
}

/// Dispatch a prompt (`prompt`, `prompt_observed`, `inject_turn`, `inject_turn_observed`) over
/// `AcpSessionPort`.
///
/// For headed terminal bridges that emit `_nexus/session/reception`, settles as soon as
/// `api_accepted` fires (closing the observer attachment without cancelling native work).
pub(crate) async fn dispatch_prompt(
    port: &dyn AcpSessionPort,
    recipient: &SessionId,
    agent_id: Option<AgentId>,
    text: &str,
    dispatch_kind: &str,
    mut accepted: Option<(Arc<dyn EventSink>, WsEvent)>,
) -> Result<(), AcpDispatchError> {
    let mut attachment = attach_and_initialize(port, recipient, agent_id).await?;
    if let Err(err) = send_prompt_request(&mut attachment, text, dispatch_kind).await {
        let _ = attachment.close().await;
        return Err(err);
    }

    let result = loop {
        match attachment.recv().await {
            Ok(Some(inbound)) => {
                let val = inbound.message().value();
                if let Some(reception) = parse_reception(val) {
                    if matches!(reception, ReceptionEvent::ApiAccepted) {
                        emit_once(&mut accepted).await;
                        break Ok(());
                    }
                    continue;
                }
                if val.get("method").and_then(Value::as_str) == Some("session/update") {
                    emit_once(&mut accepted).await;
                    continue;
                }
                if is_response_for(val, PROMPT_ID) {
                    if let Some(error_obj) = val.get("error") {
                        break Err(AcpDispatchError::PromptFailed {
                            reason: extract_rpc_error_reason(error_obj),
                        });
                    }
                    emit_once(&mut accepted).await;
                    break Ok(());
                }
            }
            Ok(None) => break Err(AcpDispatchError::Port(AcpPortError::Closed)),
            Err(err) => break Err(AcpDispatchError::Port(err)),
        }
    };
    let _ = attachment.close().await;
    result
}

/// Dispatch an operator prompt over `AcpSessionPort`, returning its [`OperatorPromptAdmission`].
///
/// When a headed terminal admits the prompt as `NativeQueued` or `Written` before `api_accepted`,
/// spawns a lightweight watcher holding the attachment until `api_accepted` fires (so
/// `accepted_event` is still emitted on submit) or the turn ends, then closes cleanly.
pub(crate) async fn admit_operator_prompt(
    port: &dyn AcpSessionPort,
    recipient: &SessionId,
    agent_id: Option<AgentId>,
    text: &str,
    events: Arc<dyn EventSink>,
    accepted_event: WsEvent,
) -> PortResult<OperatorPromptAdmission> {
    let mut attachment = attach_and_initialize(port, recipient, agent_id)
        .await
        .map_err(AcpDispatchError::into_contract_error)?;
    if let Err(err) = send_prompt_request(&mut attachment, text, "operator").await {
        let _ = attachment.close().await;
        return Err(err.into_contract_error());
    }

    let mut accepted = Some((events, accepted_event));
    loop {
        match attachment.recv().await {
            Ok(Some(inbound)) => {
                let val = inbound.message().value();
                if let Some(reception) = parse_reception(val) {
                    match reception {
                        ReceptionEvent::ApiAccepted => {
                            emit_once(&mut accepted).await;
                            let _ = attachment.close().await;
                            return Ok(OperatorPromptAdmission::Submitted);
                        }
                        ReceptionEvent::TerminalReceived(OperatorPromptAdmission::Submitted) => {
                            // Never return Submitted before api_accepted confirms receipt.
                            continue;
                        }
                        ReceptionEvent::TerminalReceived(admission) => {
                            tokio::spawn(async move {
                                let mut accepted = accepted;
                                loop {
                                    match attachment.recv().await {
                                        Ok(Some(inbound)) => {
                                            let val = inbound.message().value();
                                            if matches!(
                                                parse_reception(val),
                                                Some(ReceptionEvent::ApiAccepted)
                                            ) {
                                                emit_once(&mut accepted).await;
                                                break;
                                            }
                                            if is_response_for(val, PROMPT_ID) {
                                                if val.get("error").is_none() {
                                                    emit_once(&mut accepted).await;
                                                }
                                                break;
                                            }
                                        }
                                        Ok(None) | Err(_) => break,
                                    }
                                }
                                let _ = attachment.close().await;
                            });
                            return Ok(admission);
                        }
                    }
                }
                if val.get("method").and_then(Value::as_str) == Some("session/update") {
                    emit_once(&mut accepted).await;
                    continue;
                }
                if is_response_for(val, PROMPT_ID) {
                    if let Some(error_obj) = val.get("error") {
                        let reason = extract_rpc_error_reason(error_obj);
                        let _ = attachment.close().await;
                        return Err(AcpDispatchError::PromptFailed { reason }.into_contract_error());
                    }
                    emit_once(&mut accepted).await;
                    let _ = attachment.close().await;
                    return Ok(OperatorPromptAdmission::Submitted);
                }
            }
            Ok(None) => {
                let _ = attachment.close().await;
                return Err(AcpDispatchError::Port(AcpPortError::Closed).into_contract_error());
            }
            Err(err) => {
                let _ = attachment.close().await;
                return Err(AcpDispatchError::Port(err).into_contract_error());
            }
        }
    }
}

/// Dispatch a busy-session queued bus prompt over `AcpSessionPort`.
pub(crate) async fn queue_prompt_observed(
    port: &dyn AcpSessionPort,
    recipient: &SessionId,
    agent_id: Option<AgentId>,
    text: &str,
    events: Arc<dyn EventSink>,
    accepted_event: WsEvent,
) -> PortResult<BusPromptAdmission> {
    let mut attachment = attach_and_initialize(port, recipient, agent_id)
        .await
        .map_err(AcpDispatchError::into_contract_error)?;
    if let Err(err) = send_prompt_request(&mut attachment, text, "bus_queued").await {
        let _ = attachment.close().await;
        return Err(err.into_contract_error());
    }

    let mut accepted = Some((events, accepted_event));
    loop {
        match attachment.recv().await {
            Ok(Some(inbound)) => {
                let val = inbound.message().value();
                if let Some(reception) = parse_reception(val) {
                    match reception {
                        ReceptionEvent::ApiAccepted => {
                            emit_once(&mut accepted).await;
                            let _ = attachment.close().await;
                            return Ok(BusPromptAdmission::Submitted);
                        }
                        ReceptionEvent::TerminalReceived(OperatorPromptAdmission::NativeQueued) => {
                            let (tx, rx) = tokio::sync::oneshot::channel();
                            tokio::spawn(async move {
                                let mut accepted = accepted;
                                let outcome = loop {
                                    match attachment.recv().await {
                                        Ok(Some(inbound)) => {
                                            let val = inbound.message().value();
                                            if matches!(
                                                parse_reception(val),
                                                Some(ReceptionEvent::ApiAccepted)
                                            ) {
                                                emit_once(&mut accepted).await;
                                                break Ok(());
                                            }
                                            if is_response_for(val, PROMPT_ID) {
                                                if let Some(error_obj) = val.get("error") {
                                                    break Err(extract_rpc_error_reason(error_obj));
                                                }
                                                emit_once(&mut accepted).await;
                                                break Ok(());
                                            }
                                        }
                                        Ok(None) => {
                                            break Err(
                                                "ACP attachment closed before native submit".into()
                                            )
                                        }
                                        Err(err) => break Err(err.to_string()),
                                    }
                                };
                                let _ = tx.send(outcome);
                                let _ = attachment.close().await;
                            });
                            let settlement: nexus_contracts::NativeQueueSettlement =
                                Box::pin(async move {
                                    rx.await.unwrap_or_else(|_| {
                                        Err("native queue settlement cancelled".into())
                                    })
                                });
                            return Ok(BusPromptAdmission::NativeQueued(settlement));
                        }
                        ReceptionEvent::TerminalReceived(_) => {
                            // Keep awaiting api_accepted or prompt response.
                            continue;
                        }
                    }
                }
                if val.get("method").and_then(Value::as_str) == Some("session/update") {
                    emit_once(&mut accepted).await;
                    continue;
                }
                if is_response_for(val, PROMPT_ID) {
                    if let Some(error_obj) = val.get("error") {
                        let reason = extract_rpc_error_reason(error_obj);
                        let _ = attachment.close().await;
                        return Err(AcpDispatchError::PromptFailed { reason }.into_contract_error());
                    }
                    emit_once(&mut accepted).await;
                    let _ = attachment.close().await;
                    return Ok(BusPromptAdmission::Submitted);
                }
            }
            Ok(None) => {
                let _ = attachment.close().await;
                return Err(AcpDispatchError::Port(AcpPortError::Closed).into_contract_error());
            }
            Err(err) => {
                let _ = attachment.close().await;
                return Err(AcpDispatchError::Port(err).into_contract_error());
            }
        }
    }
}

/// Dispatch a sequenced operator steer (interrupt awaited before prompt) over `AcpSessionPort`.
pub(crate) async fn steer_observed(
    port: &dyn AcpSessionPort,
    recipient: &SessionId,
    agent_id: Option<AgentId>,
    text: &str,
    events: Arc<dyn EventSink>,
    accepted_event: WsEvent,
) -> PortResult<SteerResponse> {
    let mut attachment = attach_and_initialize(port, recipient, agent_id)
        .await
        .map_err(AcpDispatchError::into_contract_error)?;

    if let Err(err) = send_prompt_request(&mut attachment, text, "steer").await {
        let _ = attachment.close().await;
        return Err(err.into_contract_error());
    }

    let mut accepted = Some((events, accepted_event));
    let result = loop {
        match attachment.recv().await {
            Ok(Some(inbound)) => {
                let val = inbound.message().value();
                if matches!(parse_reception(val), Some(ReceptionEvent::ApiAccepted)) {
                    emit_once(&mut accepted).await;
                    break Ok(());
                }
                if val.get("method").and_then(Value::as_str) == Some("session/update") {
                    emit_once(&mut accepted).await;
                    continue;
                }
                if is_response_for(val, PROMPT_ID) {
                    if let Some(error_obj) = val.get("error") {
                        break Err(AcpDispatchError::PromptFailed {
                            reason: extract_rpc_error_reason(error_obj),
                        });
                    }
                    emit_once(&mut accepted).await;
                    break Ok(());
                }
            }
            Ok(None) => break Err(AcpDispatchError::Port(AcpPortError::Closed)),
            Err(err) => break Err(AcpDispatchError::Port(err)),
        }
    };
    let _ = attachment.close().await;
    result.map_err(AcpDispatchError::into_contract_error)?;
    Ok(SteerResponse {
        session_id: Some(recipient.clone()),
        accepted: true,
        delivery: SteerDelivery::InterruptedAndStarted,
        turn_id: None,
    })
}

/// Dispatch a bus batch over `AcpSessionPort`, preserving `InjectError` classification.
pub(crate) async fn inject_turn_observed(
    port: &dyn AcpSessionPort,
    recipient: &SessionId,
    agent_id: Option<AgentId>,
    text: &str,
    events: Arc<dyn EventSink>,
    accepted_event: WsEvent,
) -> InjectResult<()> {
    dispatch_prompt(
        port,
        recipient,
        agent_id,
        text,
        "bus",
        Some((events, accepted_event)),
    )
    .await
    .map_err(|err| err.into_inject_error(recipient))
}

/// Dispatch an active-turn stop over `AcpSessionPort` (`_nexus/session/stop`).
pub(crate) async fn stop_active_turn(
    port: &dyn AcpSessionPort,
    recipient: &SessionId,
    agent_id: Option<AgentId>,
    mode: nexus_contracts::ports::StopMode,
) -> Result<(), AcpDispatchError> {
    let mut attachment = attach_and_initialize(port, recipient, agent_id).await?;
    if !attachment.profile().send_methods.contains(STOP) {
        let _ = attachment.close().await;
        return Err(AcpDispatchError::Port(AcpPortError::UnsupportedMethod));
    }
    let req = build_request(json!({
        "jsonrpc": "2.0",
        "id": STOP_ID,
        "method": STOP,
        "params": {
            "sessionId": PRIMARY_SESSION_ID,
            "deliverQueued": matches!(mode, nexus_contracts::ports::StopMode::DeliverQueued)
        }
    }))?;
    if let Err(err) = attachment.sender().send(req).await {
        let _ = attachment.close().await;
        return Err(AcpDispatchError::Port(err));
    }
    let result = loop {
        match attachment.recv().await {
            Ok(Some(inbound)) => {
                let val = inbound.message().value();
                if is_response_for(val, STOP_ID) {
                    if let Some(error_obj) = val.get("error") {
                        break Err(AcpDispatchError::PromptFailed {
                            reason: extract_rpc_error_reason(error_obj),
                        });
                    }
                    break Ok(());
                }
            }
            Ok(None) => break Err(AcpDispatchError::Port(AcpPortError::Closed)),
            Err(err) => break Err(AcpDispatchError::Port(err)),
        }
    };
    let _ = attachment.close().await;
    result
}

/// Dispatch native context compaction (with optional instructions) over `AcpSessionPort`
/// (`_nexus/session/compact`).
pub(crate) async fn compact(
    port: &dyn AcpSessionPort,
    recipient: &SessionId,
    agent_id: Option<AgentId>,
    instructions: Option<&str>,
) -> Result<Value, AcpDispatchError> {
    let mut attachment = attach_and_initialize(port, recipient, agent_id).await?;
    if !attachment.profile().send_methods.contains(COMPACT) {
        let _ = attachment.close().await;
        return Err(AcpDispatchError::Port(AcpPortError::UnsupportedMethod));
    }
    let mut params = json!({ "sessionId": PRIMARY_SESSION_ID });
    if let Some(note) = instructions.map(str::trim).filter(|s| !s.is_empty()) {
        params["instructions"] = json!(note);
    }
    let req = build_request(json!({
        "jsonrpc": "2.0",
        "id": COMPACT_ID,
        "method": COMPACT,
        "params": params
    }))?;
    if let Err(err) = attachment.sender().send(req).await {
        let _ = attachment.close().await;
        return Err(AcpDispatchError::Port(err));
    }
    let result = loop {
        match attachment.recv().await {
            Ok(Some(inbound)) => {
                let val = inbound.message().value();
                if is_response_for(val, COMPACT_ID) {
                    if let Some(error_obj) = val.get("error") {
                        break Err(AcpDispatchError::PromptFailed {
                            reason: extract_rpc_error_reason(error_obj),
                        });
                    }
                    break Ok(val.get("result").cloned().unwrap_or_else(|| json!({})));
                }
            }
            Ok(None) => break Err(AcpDispatchError::Port(AcpPortError::Closed)),
            Err(err) => break Err(AcpDispatchError::Port(err)),
        }
    };
    let _ = attachment.close().await;
    result
}
