//! Codex hook-capability declarations and body-free [`HarnessHookRecord`] adapters (`T-341`).
//!
//! Declares Codex's honest hook capability matrix across `Headed` (Codex app-server bridge +
//! remote TUI), `AppServer` (Codex app-server JSON-RPC), and `HeadlessAcp` (`codex-acp`), and
//! translates real Codex app-server lifecycle, approval, and elicitation events into strictly
//! body-free [`HarnessHookRecord`]s (`T-209` record-first, zero raw prompts/commands/answers).

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use nexus_harness_core::{
    AcpMapping, CapabilitySupport, DecisionAuditRecord, DecisionLifecycleState,
    ElicitationDecisionOutcome, HarnessHookCapabilities, HarnessHookRecord, HarnessMode,
    HookCapabilityEntry, HookKind, HookRecordPort, PermissionRequestRecord,
    HOOK_CONTRACT_SCHEMA_VERSION,
};
use serde_json::{json, Map, Value};

use super::protocol::{method, thread_id_of};

static FALLBACK_LISTENER_INCARNATION: AtomicU64 = AtomicU64::new(0);

/// Pinned Codex app-server CLI version verified for this capability matrix.
pub const CODEX_PINNED_VENDOR_VERSION: &str = "0.172.0";

/// Coarse Codex app-server lifecycle notifications emitted as body-free `HookKind::Listener`
/// records on the bound main thread.
pub const CODEX_APP_SERVER_LISTENER_EVENTS: &[&str] = &[
    method::THREAD_STARTED,
    method::TURN_STARTED,
    method::TURN_COMPLETED,
    method::TURN_FAILED,
    method::THREAD_COMPACTED,
];

/// Native Codex app-server approval server-requests brokered through
/// [`nexus_harness_core::HookDecisionPort`] as standard ACP v1 `session/request_permission`.
pub const CODEX_APP_SERVER_APPROVAL_EVENTS: &[&str] = &[
    method::CMD_REQUEST_APPROVAL,
    method::FILE_REQUEST_APPROVAL,
    method::PERMISSIONS_REQUEST_APPROVAL,
];

/// Bounded timeout for persisting one hook record so a slow or hung [`HookRecordPort`] never
/// stalls the Codex app-server forwarder or approval/question tasks.
pub(crate) const HOOK_RECORD_APPEND_TIMEOUT: Duration = Duration::from_secs(5);

/// Current wall-clock timestamp in milliseconds since Unix epoch.
pub(crate) fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or_default()
}

/// Return Codex's verified, honest hook-capability matrix for `mode`.
///
/// Headed Codex launches in Nexus run over the structured Codex app-server bridge
/// (`HeadedRuntimeKind::CodexAppServer`), so `HarnessMode::Headed` and `HarnessMode::AppServer`
/// advertise the exact same wired app-server request and lifecycle listener surface. Every
/// `Native` entry corresponds to wired production handling; unsupported or unwired surfaces are
/// declared explicitly as `Unavailable` or `Impossible` with standard ACP v1 mappings only.
pub fn codex_hook_capabilities(mode: HarnessMode) -> HarnessHookCapabilities {
    match mode {
        HarnessMode::Headed | HarnessMode::AppServer => {
            let mut entries: Vec<HookCapabilityEntry> = CODEX_APP_SERVER_LISTENER_EVENTS
                .iter()
                .map(|event| HookCapabilityEntry {
                    kind: HookKind::Listener,
                    event: (*event).to_string(),
                    support: CapabilitySupport::Native,
                    acp_mapping: AcpMapping::SessionUpdate,
                })
                .collect();

            entries.extend(CODEX_APP_SERVER_APPROVAL_EVENTS.iter().map(|event| {
                HookCapabilityEntry {
                    kind: HookKind::Request,
                    event: (*event).to_string(),
                    support: CapabilitySupport::Native,
                    acp_mapping: AcpMapping::SessionRequestPermission,
                }
            }));

            entries.extend([
                HookCapabilityEntry {
                    kind: HookKind::Request,
                    event: method::TOOL_REQUEST_USER_INPUT.to_string(),
                    support: CapabilitySupport::Native,
                    acp_mapping: AcpMapping::ElicitationCreate,
                },
                HookCapabilityEntry {
                    kind: HookKind::Request,
                    event: "mcpServer/elicitation/request".to_string(),
                    support: CapabilitySupport::Unavailable {
                        reason:
                            "MCP server elicitation requests are not wired in the Codex app-server bridge"
                                .to_string(),
                    },
                    acp_mapping: AcpMapping::ElicitationCreate,
                },
                HookCapabilityEntry {
                    kind: HookKind::Gate,
                    event: "PreToolUse".to_string(),
                    support: CapabilitySupport::Unavailable {
                        reason:
                            "Codex app-server exposes approval requests rather than a synchronous PreToolUse gate"
                                .to_string(),
                    },
                    acp_mapping: AcpMapping::None,
                },
                HookCapabilityEntry {
                    kind: HookKind::Injector,
                    event: "turn/start".to_string(),
                    support: CapabilitySupport::Unavailable {
                        reason: "pre-turn context injection hook is not wired on Codex app-server"
                            .to_string(),
                    },
                    acp_mapping: AcpMapping::None,
                },
                HookCapabilityEntry {
                    kind: HookKind::Transformer,
                    event: "item/completed".to_string(),
                    support: CapabilitySupport::Impossible,
                    acp_mapping: AcpMapping::None,
                },
                HookCapabilityEntry {
                    kind: HookKind::LoopControl,
                    event: "turn/completed".to_string(),
                    support: CapabilitySupport::Unavailable {
                        reason:
                            "turn continuation loop-control hook is not wired on Codex app-server"
                                .to_string(),
                    },
                    acp_mapping: AcpMapping::None,
                },
                HookCapabilityEntry {
                    kind: HookKind::ModelTransport,
                    event: "model/list".to_string(),
                    support: CapabilitySupport::Unavailable {
                        reason: "model/transport override hook is not wired on Codex app-server"
                            .to_string(),
                    },
                    acp_mapping: AcpMapping::None,
                },
                HookCapabilityEntry {
                    kind: HookKind::DelegatedExecution,
                    event: "dynamicToolCall".to_string(),
                    support: CapabilitySupport::Unavailable {
                        reason:
                            "delegated tool execution callback is not wired on Codex app-server"
                                .to_string(),
                    },
                    acp_mapping: AcpMapping::None,
                },
            ]);

            HarnessHookCapabilities {
                schema_version: HOOK_CONTRACT_SCHEMA_VERSION,
                harness: "codex".to_string(),
                mode,
                vendor_version: Some(CODEX_PINNED_VENDOR_VERSION.to_string()),
                entries,
            }
        }
        HarnessMode::HeadlessAcp => HarnessHookCapabilities {
            schema_version: HOOK_CONTRACT_SCHEMA_VERSION,
            harness: "codex".to_string(),
            mode,
            // `codex-acp` is a separate headless bridge without independent pinned baseline
            // provenance here; never attach the app-server CLI baseline to it.
            vendor_version: None,
            entries: vec![
                HookCapabilityEntry {
                    kind: HookKind::Request,
                    event: "session/request_permission".to_string(),
                    support: CapabilitySupport::Native,
                    acp_mapping: AcpMapping::SessionRequestPermission,
                },
                HookCapabilityEntry {
                    kind: HookKind::Listener,
                    event: "session/update".to_string(),
                    support: CapabilitySupport::Native,
                    acp_mapping: AcpMapping::SessionUpdate,
                },
                HookCapabilityEntry {
                    kind: HookKind::Request,
                    event: "elicitation/create".to_string(),
                    support: CapabilitySupport::Unavailable {
                        reason: "headless ACP engine does not wire elicitation/create yet"
                            .to_string(),
                    },
                    acp_mapping: AcpMapping::ElicitationCreate,
                },
                HookCapabilityEntry {
                    kind: HookKind::Gate,
                    event: "PreToolUse".to_string(),
                    support: CapabilitySupport::Unavailable {
                        reason:
                            "headless ACP exposes session/request_permission rather than a PreToolUse gate"
                                .to_string(),
                    },
                    acp_mapping: AcpMapping::None,
                },
                HookCapabilityEntry {
                    kind: HookKind::Transformer,
                    event: "session/update".to_string(),
                    support: CapabilitySupport::Impossible,
                    acp_mapping: AcpMapping::None,
                },
            ],
        },
    }
}

fn non_empty_str<'a>(value: Option<&'a Value>) -> Option<&'a str> {
    value
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

fn extract_turn_id(params: &Value) -> Option<&str> {
    non_empty_str(params.get("turnId")).or_else(|| non_empty_str(params.pointer("/turn/id")))
}

fn extract_item_id(params: &Value) -> Option<&str> {
    non_empty_str(params.get("itemId")).or_else(|| non_empty_str(params.pointer("/item/id")))
}

fn insert_provenance(map: &mut Map<String, Value>, method_name: &str, params: &Value) {
    if let Some(thread_id) = thread_id_of(method_name, params) {
        let trimmed = thread_id.trim();
        if !trimmed.is_empty() {
            map.insert("threadId".into(), Value::String(trimmed.to_string()));
        }
    }
    if let Some(turn_id) = extract_turn_id(params) {
        map.insert("turnId".into(), Value::String(turn_id.to_string()));
    }
    if let Some(item_id) = extract_item_id(params) {
        map.insert("itemId".into(), Value::String(item_id.to_string()));
    }
}

/// Translate one coarse Codex app-server lifecycle notification on the bound main thread into a
/// strictly body-free [`HarnessHookRecord`].
///
/// Returns `None` for streaming deltas, tool items, and any method outside
/// [`CODEX_APP_SERVER_LISTENER_EVENTS`]. Includes `incarnation` in `occurrence_id` so forwarder
/// replacements for the same `runtime_id` never repeat occurrence IDs, preserves canonical Nexus
/// `session_id` and `runtime_id` while carrying Codex `threadId`/`turnId`/`itemId` provenance in
/// `payload`, and never copies prompt text, assistant output, command strings, or raw error
/// messages.
pub fn codex_notification_to_hook_record(
    method_name: &str,
    params: &Value,
    session_id: &str,
    runtime_id: &str,
    incarnation: &str,
    sequence: u64,
    recorded_at_ms: u64,
) -> Option<HarnessHookRecord> {
    if !CODEX_APP_SERVER_LISTENER_EVENTS.contains(&method_name) {
        return None;
    }

    let mut payload = Map::new();
    insert_provenance(&mut payload, method_name, params);

    match method_name {
        method::TURN_COMPLETED => {
            if let Some(status) = non_empty_str(params.pointer("/turn/status")) {
                if matches!(
                    status,
                    "completed" | "interrupted" | "failed" | "inProgress" | "cancelled"
                ) {
                    payload.insert("status".into(), Value::String(status.to_string()));
                }
            }
        }
        method::TURN_FAILED => {
            let will_retry = params
                .get("willRetry")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            payload.insert("willRetry".into(), Value::Bool(will_retry));
        }
        _ => {}
    }

    let incarnation_trimmed = incarnation.trim();
    let occurrence_id = if incarnation_trimmed.is_empty() {
        let fallback = FALLBACK_LISTENER_INCARNATION.fetch_add(1, Ordering::Relaxed) + 1;
        format!("codex:{runtime_id}:inc-{fallback}:{method_name}:{sequence}")
    } else {
        format!("codex:{runtime_id}:{incarnation_trimmed}:{method_name}:{sequence}")
    };

    Some(HarnessHookRecord {
        schema_version: HOOK_CONTRACT_SCHEMA_VERSION,
        occurrence_id,
        harness: "codex".to_string(),
        mode: HarnessMode::AppServer,
        kind: HookKind::Listener,
        event: method_name.to_string(),
        session_id: session_id.to_string(),
        runtime_id: runtime_id.to_string(),
        recorded_at_ms,
        acp_mapping: AcpMapping::SessionUpdate,
        payload: Value::Object(payload),
    })
}

/// Build a strictly body-free `observed` [`HarnessHookRecord`] for a Codex app-server approval
/// request before offering it to [`nexus_harness_core::HookDecisionPort`] (`T-209` record-first).
///
/// Never copies command text, file paths, grant roots, reasons, permission profiles, or raw input.
pub fn codex_approval_observed_record(
    method_name: &str,
    params: &Value,
    request: &PermissionRequestRecord,
    recorded_at_ms: u64,
) -> HarnessHookRecord {
    let mut payload = Map::new();
    payload.insert("requestId".into(), json!(request.request_id));
    payload.insert("toolCallId".into(), json!(request.tool_call_id));
    payload.insert("method".into(), json!(method_name));
    payload.insert("optionCount".into(), json!(request.options.len()));
    if let Some(ms) = request.deadline_ms {
        payload.insert("deadlineMs".into(), json!(ms));
    }
    insert_provenance(&mut payload, method_name, params);

    HarnessHookRecord {
        schema_version: HOOK_CONTRACT_SCHEMA_VERSION,
        occurrence_id: format!(
            "codex:{}:{}:observed",
            request.runtime_id, request.request_id
        ),
        harness: "codex".to_string(),
        mode: HarnessMode::AppServer,
        kind: HookKind::Request,
        event: method_name.to_string(),
        session_id: request.session_id.clone(),
        runtime_id: request.runtime_id.clone(),
        recorded_at_ms,
        acp_mapping: AcpMapping::SessionRequestPermission,
        payload: Value::Object(payload),
    }
}

/// Build a strictly body-free `settled` [`HarnessHookRecord`] for a Codex app-server approval
/// outcome from its [`DecisionAuditRecord`] and Codex thread provenance.
pub fn codex_approval_settled_record(
    method_name: &str,
    params: &Value,
    request: &PermissionRequestRecord,
    audit: &DecisionAuditRecord,
) -> HarnessHookRecord {
    let mut payload = match serde_json::to_value(audit) {
        Ok(Value::Object(map)) => map,
        _ => Map::new(),
    };
    insert_provenance(&mut payload, method_name, params);

    HarnessHookRecord {
        schema_version: HOOK_CONTRACT_SCHEMA_VERSION,
        occurrence_id: format!(
            "codex:{}:{}:settled",
            request.runtime_id, request.request_id
        ),
        harness: "codex".to_string(),
        mode: HarnessMode::AppServer,
        kind: HookKind::Listener,
        event: format!("{method_name}.settled"),
        session_id: request.session_id.clone(),
        runtime_id: request.runtime_id.clone(),
        recorded_at_ms: audit.recorded_at_ms,
        acp_mapping: AcpMapping::None,
        payload: Value::Object(payload),
    }
}

/// Build a strictly body-free `settled` [`HarnessHookRecord`] for a Codex app-server
/// `item/tool/requestUserInput` elicitation outcome.
///
/// Never includes question text, headers, option labels, answer content, or secret values.
pub fn codex_elicitation_settled_record(
    params: &Value,
    permission_record: &PermissionRequestRecord,
    outcome: &ElicitationDecisionOutcome,
    state: DecisionLifecycleState,
    responded: bool,
    recorded_at_ms: u64,
) -> HarnessHookRecord {
    let mut payload = Map::new();
    payload.insert("requestId".into(), json!(permission_record.request_id));
    payload.insert("toolCallId".into(), json!(permission_record.tool_call_id));
    payload.insert("state".into(), json!(state));
    payload.insert("responded".into(), json!(responded));
    match outcome {
        ElicitationDecisionOutcome::Answered {
            action,
            answered_by,
            ..
        } => {
            let safe_action = match action.as_str() {
                "accept" | "decline" | "cancel" => action.as_str(),
                _ => "other",
            };
            payload.insert("outcomeKind".into(), json!("answered"));
            payload.insert("action".into(), json!(safe_action));
            payload.insert("answeredBy".into(), json!(answered_by));
        }
        ElicitationDecisionOutcome::Cancelled {
            reason,
            answered_by,
        } => {
            payload.insert("outcomeKind".into(), json!("cancelled"));
            payload.insert("cancelReason".into(), json!(reason));
            payload.insert("answeredBy".into(), json!(answered_by));
        }
    }
    insert_provenance(&mut payload, method::TOOL_REQUEST_USER_INPUT, params);

    HarnessHookRecord {
        schema_version: HOOK_CONTRACT_SCHEMA_VERSION,
        occurrence_id: format!(
            "codex:{}:{}:settled",
            permission_record.runtime_id, permission_record.request_id
        ),
        harness: "codex".to_string(),
        mode: HarnessMode::AppServer,
        kind: HookKind::Listener,
        event: format!("{}.settled", method::TOOL_REQUEST_USER_INPUT),
        session_id: permission_record.session_id.clone(),
        runtime_id: permission_record.runtime_id.clone(),
        recorded_at_ms,
        acp_mapping: AcpMapping::None,
        payload: Value::Object(payload),
    }
}

/// Persist one hook record with a bounded timeout, logging only body-free metadata on failure so
/// settled/listener audit errors never deadlock or crash the app-server loop.
pub(crate) async fn append_hook_record_best_effort(
    port: &Arc<dyn HookRecordPort>,
    record: HarnessHookRecord,
    context: &str,
) {
    let occurrence_id = record.occurrence_id.clone();
    let event = record.event.clone();
    let session_id = record.session_id.clone();
    match tokio::time::timeout(HOOK_RECORD_APPEND_TIMEOUT, port.append_record(record)).await {
        Ok(Ok(_)) => {}
        Ok(Err(error)) => {
            tracing::warn!(
                target: "nexus::codex_hooks",
                context,
                occurrence_id = %occurrence_id,
                event = %event,
                session_id = %session_id,
                %error,
                "failed to persist codex hook record"
            );
        }
        Err(_) => {
            tracing::warn!(
                target: "nexus::codex_hooks",
                context,
                occurrence_id = %occurrence_id,
                event = %event,
                session_id = %session_id,
                timeout_ms = HOOK_RECORD_APPEND_TIMEOUT.as_millis() as u64,
                "timed out persisting codex hook record"
            );
        }
    }
}
