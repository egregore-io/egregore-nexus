//! Hermes hook-capability declarations and body-free [`HarnessHookRecord`] builders (`T-341`).
//!
//! Declares Hermes's honest hook capability matrix across `Headed` (Hermes gateway bridge +
//! `HOOK.yaml` lifecycle hook), `HeadlessAcp` (`hermes acp`), and `AppServer` (unsupported), and
//! constructs strictly body-free [`HarnessHookRecord`]s (`T-209`) for the coarse lifecycle events
//! actually observed by the headed Hermes gateway bridge.

use nexus_harness_core::{
    AcpMapping, CapabilitySupport, HarnessHookCapabilities, HarnessHookRecord, HarnessMode,
    HookCapabilityEntry, HookKind, HOOK_CONTRACT_SCHEMA_VERSION,
};
use serde_json::{Map, Value};

/// Pinned headed Hermes CLI version verified for the gateway bridge capability matrix.
pub const HERMES_PINNED_VENDOR_VERSION: &str = "0.17.0";

/// Coarse lifecycle events emitted as strictly body-free `HookKind::Listener` records by the
/// headed Hermes gateway bridge. Every entry here corresponds to wired production bridge logic.
pub const HERMES_GATEWAY_LISTENER_EVENTS: &[&str] = &[
    "gateway.subscribed",
    "agent:start",
    "agent:end",
    "source_closed",
    "turn.processing_started",
    "turn.delivered",
    "tool.call",
    "turn.end",
];

/// Maximum character length for bounded identifier tokens persisted in body-free hook payloads.
const MAX_IDENTIFIER_CHARS: usize = 128;

/// Return Hermes's verified, honest hook-capability matrix for `mode`.
///
/// - `HarnessMode::Headed`: declares `Native` only for the coarse lifecycle listeners actually
///   wired in `HermesGatewayBridge`; approval/elicitation/gate/injection/loop-control/delegation
///   surfaces not exposed by the Hermes gateway bridge are explicitly declared `Unavailable` or
///   `Impossible`.
/// - `HarnessMode::HeadlessAcp`: declares standard ACP v1 `session/request_permission` and
///   `session/update` as `Native` with `vendor_version: None` (user-installed `hermes acp`).
/// - `HarnessMode::AppServer`: unavailable (Hermes has no app-server mode).
pub fn hermes_hook_capabilities(mode: HarnessMode) -> HarnessHookCapabilities {
    match mode {
        HarnessMode::Headed => {
            let mut entries: Vec<HookCapabilityEntry> = HERMES_GATEWAY_LISTENER_EVENTS
                .iter()
                .map(|event| HookCapabilityEntry {
                    kind: HookKind::Listener,
                    event: (*event).to_string(),
                    support: CapabilitySupport::Native,
                    acp_mapping: AcpMapping::SessionUpdate,
                })
                .collect();

            entries.extend([
                HookCapabilityEntry {
                    kind: HookKind::Request,
                    event: "approval.request".to_string(),
                    support: CapabilitySupport::Unavailable {
                        reason: "Hermes gateway profile runs with approvals disabled and exposes no approval request callback on the bridge".to_string(),
                    },
                    acp_mapping: AcpMapping::SessionRequestPermission,
                },
                HookCapabilityEntry {
                    kind: HookKind::Request,
                    event: "elicitation/create".to_string(),
                    support: CapabilitySupport::Unavailable {
                        reason: "Hermes gateway bridge exposes no structured user question or elicitation callback".to_string(),
                    },
                    acp_mapping: AcpMapping::ElicitationCreate,
                },
                HookCapabilityEntry {
                    kind: HookKind::Gate,
                    event: "PreToolUse".to_string(),
                    support: CapabilitySupport::Unavailable {
                        reason: "Hermes gateway exposes no synchronous pre-tool policy gate"
                            .to_string(),
                    },
                    acp_mapping: AcpMapping::None,
                },
                HookCapabilityEntry {
                    kind: HookKind::Injector,
                    event: "agent:start".to_string(),
                    support: CapabilitySupport::Unavailable {
                        reason: "Hermes gateway hook is observation-only and does not support pre-turn context injection".to_string(),
                    },
                    acp_mapping: AcpMapping::None,
                },
                HookCapabilityEntry {
                    kind: HookKind::Transformer,
                    event: "agent:end".to_string(),
                    support: CapabilitySupport::Impossible,
                    acp_mapping: AcpMapping::None,
                },
                HookCapabilityEntry {
                    kind: HookKind::LoopControl,
                    event: "agent:end".to_string(),
                    support: CapabilitySupport::Unavailable {
                        reason: "Hermes gateway exposes no turn continuation loop-control hook"
                            .to_string(),
                    },
                    acp_mapping: AcpMapping::None,
                },
                HookCapabilityEntry {
                    kind: HookKind::ModelTransport,
                    event: "model_config".to_string(),
                    support: CapabilitySupport::Unavailable {
                        reason: "model/transport hook override is not exposed through the unified hook contract".to_string(),
                    },
                    acp_mapping: AcpMapping::None,
                },
                HookCapabilityEntry {
                    kind: HookKind::DelegatedExecution,
                    event: "tool.execute".to_string(),
                    support: CapabilitySupport::Unavailable {
                        reason: "Hermes gateway exposes no delegated tool execution callback"
                            .to_string(),
                    },
                    acp_mapping: AcpMapping::None,
                },
            ]);

            HarnessHookCapabilities {
                schema_version: HOOK_CONTRACT_SCHEMA_VERSION,
                harness: crate::HARNESS_ID.to_string(),
                mode,
                vendor_version: Some(HERMES_PINNED_VENDOR_VERSION.to_string()),
                entries,
            }
        }
        HarnessMode::HeadlessAcp => HarnessHookCapabilities {
            schema_version: HOOK_CONTRACT_SCHEMA_VERSION,
            harness: crate::HARNESS_ID.to_string(),
            mode,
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
                        reason: "headless ACP exposes session/request_permission rather than a PreToolUse gate".to_string(),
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
        HarnessMode::AppServer => HarnessHookCapabilities::unavailable(crate::HARNESS_ID, mode),
    }
}

fn bounded_token(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    Some(trimmed.chars().take(MAX_IDENTIFIER_CHARS).collect())
}

fn normalized_tool_status(raw: Option<&str>) -> &'static str {
    match raw.map(str::trim) {
        Some("pending") => "pending",
        Some("in_progress" | "running") => "in_progress",
        Some("completed" | "success" | "ok") => "completed",
        Some("failed" | "error") => "failed",
        _ => "other",
    }
}

/// Extract strictly body-free metadata from a headed Hermes `tool_call` event payload.
///
/// Retains only bounded machine identifiers (`nativeSessionId`, `toolCallId`, `tool`) and a
/// normalized status enum; never copies `input`, `arguments`, `content`, `output`, `result`,
/// `error`, `title`, or prompt/secret bodies.
pub fn sanitize_hermes_tool_metadata(data: &Value, native_session_id: Option<&str>) -> Value {
    let mut payload = Map::new();
    if let Some(root) = native_session_id.and_then(bounded_token) {
        payload.insert("nativeSessionId".into(), Value::String(root));
    }
    if let Some(call_id) = data
        .get("id")
        .or_else(|| data.get("toolCallId"))
        .or_else(|| data.get("tool_call_id"))
        .and_then(Value::as_str)
        .and_then(bounded_token)
    {
        payload.insert("toolCallId".into(), Value::String(call_id));
    }
    if let Some(tool) = data
        .get("tool")
        .or_else(|| data.get("name"))
        .and_then(Value::as_str)
        .and_then(bounded_token)
    {
        payload.insert("tool".into(), Value::String(tool));
    }
    let status = normalized_tool_status(data.get("status").and_then(Value::as_str));
    payload.insert("status".into(), Value::String(status.to_string()));
    Value::Object(payload)
}

/// Build one strictly body-free `HookKind::Listener` [`HarnessHookRecord`] for a wired headed
/// Hermes gateway bridge lifecycle event.
///
/// Returns `None` for any event outside [`HERMES_GATEWAY_LISTENER_EVENTS`]. The `instance_token`
/// uniquely identifies one bridge instance so `occurrence_id` values never collide across
/// same-session bridge restarts.
pub fn hermes_gateway_hook_record(
    event: &str,
    session_id: &str,
    runtime_id: &str,
    instance_token: &str,
    sequence: u64,
    recorded_at_ms: u64,
    payload: Value,
) -> Option<HarnessHookRecord> {
    if !HERMES_GATEWAY_LISTENER_EVENTS.contains(&event) {
        return None;
    }
    let payload = match payload {
        Value::Object(map) => Value::Object(map),
        _ => Value::Object(Map::new()),
    };
    Some(HarnessHookRecord {
        schema_version: HOOK_CONTRACT_SCHEMA_VERSION,
        occurrence_id: format!("hermes:{runtime_id}:{instance_token}:{event}:{sequence}"),
        harness: crate::HARNESS_ID.to_string(),
        mode: HarnessMode::Headed,
        kind: HookKind::Listener,
        event: event.to_string(),
        session_id: session_id.to_string(),
        runtime_id: runtime_id.to_string(),
        recorded_at_ms,
        acp_mapping: AcpMapping::SessionUpdate,
        payload,
    })
}
