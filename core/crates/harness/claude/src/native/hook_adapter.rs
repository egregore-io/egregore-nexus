//! Claude Code hook-capability declarations, native listener adapter, and synchronous request
//! hook translator (`T-341` / `T-118` Slice 2C).
//!
//! Translates:
//! - Claude's 7 configured headed listener hooks into normalized [`HarnessHookRecord`]s.
//! - Claude's synchronous `PermissionRequest` hooks into standard ACP v1
//!   `session/request_permission` (or `elicitation/create` `mode: "form"` when
//!   `tool_name == "AskUserQuestion"`).
//! - Claude's synchronous `Elicitation` hooks (`mode: "form"` | `"url"`) into standard ACP v1
//!   `elicitation/create`.

use std::sync::Arc;

use nexus_harness_core::{
    AcpMapping, CapabilitySupport, DecisionCancelReason, ElicitationDecisionOutcome,
    HarnessHookCapabilities, HarnessHookRecord, HarnessMode, HookCapabilityEntry, HookKind,
    PermissionDecisionOutcome, PermissionOptionKindSpec, PermissionOptionSpec,
    PermissionRequestRecord, SynchronousHookTranslator, TranslatedHookRequest,
    HOOK_CONTRACT_SCHEMA_VERSION,
};
use serde_json::{json, Map, Value};

use crate::native::hooks::HOOK_EVENTS;
use crate::native::transcript::ClaudeHookRecord;

/// `_meta` key naming the Claude subagent that raised a request (T-476).
pub const SUBAGENT_META_KEY: &str = "nexus/subagent";

/// The Claude subagent (an Agent-tool helper) that raised a hook, read from the hook input's
/// `agent_id` / `agent_type`. Claude sends both only for hooks fired inside a subagent; the
/// session and transcript fields stay the parent's.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HookSubagent {
    pub id: String,
    pub agent_type: Option<String>,
}

impl HookSubagent {
    pub fn from_payload(payload: &Value) -> Option<Self> {
        let text = |key: &str, camel: &str, max: usize| {
            payload
                .get(key)
                .or_else(|| payload.get(camel))
                .and_then(Value::as_str)
                .map(|s| sanitize_bounded(s, max))
                .filter(|s| !s.is_empty())
        };
        Some(Self {
            id: text("agent_id", "agentId", 64)?,
            agent_type: text("agent_type", "agentType", 64),
        })
    }

    /// Short operator-facing name, e.g. `Explore subagent a5e1b57d`.
    pub fn label(&self) -> String {
        let short: String = self
            .id
            .trim_start_matches("agent-")
            .chars()
            .take(8)
            .collect();
        match &self.agent_type {
            Some(kind) => format!("{kind} subagent {short}"),
            None => format!("subagent {short}"),
        }
    }
}

/// Name the asking subagent on a translated request: its label leads the offer's title (or
/// message), `params._meta["nexus/subagent"]` carries `{id, type, label}`, and the body-free hook
/// record keeps the ids. Requests from the main agent are returned unchanged.
fn name_hook_subagent(payload: &Value, translated: TranslatedHookRequest) -> TranslatedHookRequest {
    let Some(sub) = HookSubagent::from_payload(payload) else {
        return translated;
    };
    let label = sub.label();
    let meta = json!({ "id": sub.id, "type": sub.agent_type, "label": label });
    let mark_record = |record: &mut HarnessHookRecord| {
        if let Some(obj) = record.payload.as_object_mut() {
            obj.insert("subagentId".into(), Value::String(sub.id.clone()));
            if let Some(kind) = &sub.agent_type {
                obj.insert("subagentType".into(), Value::String(kind.clone()));
            }
        }
    };
    let prefix = |value: Option<&mut Value>| {
        if let Some(Value::String(text)) = value {
            *text = sanitize_bounded(&format!("{label}: {text}"), 240);
        }
    };
    let add_meta = |params: &mut Value| {
        if let Some(obj) = params.as_object_mut() {
            let entry = obj.entry("_meta").or_insert_with(|| json!({}));
            if let Some(m) = entry.as_object_mut() {
                m.insert(SUBAGENT_META_KEY.into(), meta.clone());
            }
        }
    };
    match translated {
        TranslatedHookRequest::Permission {
            mut hook_record,
            permission_record,
            mut acp_params,
        } => {
            mark_record(&mut hook_record);
            prefix(acp_params.pointer_mut("/toolCall/title"));
            add_meta(&mut acp_params);
            TranslatedHookRequest::Permission {
                hook_record,
                permission_record,
                acp_params,
            }
        }
        TranslatedHookRequest::Elicitation {
            mut hook_record,
            permission_record,
            mut acp_params,
        } => {
            mark_record(&mut hook_record);
            prefix(acp_params.get_mut("message"));
            add_meta(&mut acp_params);
            TranslatedHookRequest::Elicitation {
                hook_record,
                permission_record,
                acp_params,
            }
        }
    }
}

/// Pinned Claude Code binary version surveyed for this capability matrix.
pub const CLAUDE_PINNED_VENDOR_VERSION: &str = "2.1.328";

/// Built-in Claude Code tool name for interactive user questions.
pub const ASK_USER_QUESTION_TOOL: &str = "AskUserQuestion";

/// Maximum questions admitted in a single `AskUserQuestion` payload (matches Claude 2.1.328).
const MAX_ASK_QUESTIONS: usize = 4;

/// Maximum options admitted per `AskUserQuestion` question.
const MAX_ASK_OPTIONS: usize = 16;

/// Concrete [`SynchronousHookTranslator`] for headed Claude Code request hooks.
#[derive(Debug, Clone, Copy, Default)]
pub struct ClaudeSynchronousHookTranslator;

/// Construct a shared [`SynchronousHookTranslator`] for Claude Code.
pub fn claude_synchronous_hook_translator() -> Arc<dyn SynchronousHookTranslator> {
    Arc::new(ClaudeSynchronousHookTranslator)
}

impl SynchronousHookTranslator for ClaudeSynchronousHookTranslator {
    fn harness_id(&self) -> &'static str {
        "claude"
    }

    fn translate_request(
        &self,
        event: &str,
        payload: &Value,
        session_id: &str,
        runtime_id: &str,
        request_id: &str,
        recorded_at_ms: u64,
        deadline_ms: Option<u64>,
    ) -> Result<TranslatedHookRequest, String> {
        let translated = match event {
            "PermissionRequest" => {
                if is_ask_user_question_payload(payload) {
                    let (hook_record, permission_record, acp_params) =
                        claude_ask_user_question_to_acp_records(
                            payload,
                            session_id,
                            runtime_id,
                            request_id,
                            recorded_at_ms,
                            deadline_ms,
                        )?;
                    Ok(TranslatedHookRequest::Elicitation {
                        hook_record,
                        permission_record,
                        acp_params,
                    })
                } else {
                    let (hook_record, permission_record, acp_params) =
                        claude_permission_request_to_acp_records(
                            payload,
                            session_id,
                            runtime_id,
                            request_id,
                            recorded_at_ms,
                            deadline_ms,
                        );
                    Ok(TranslatedHookRequest::Permission {
                        hook_record,
                        permission_record,
                        acp_params,
                    })
                }
            }
            "PreToolUse" if is_ask_user_question_payload(payload) => {
                let (hook_record, permission_record, acp_params) =
                    claude_ask_user_question_to_acp_records(
                        payload,
                        session_id,
                        runtime_id,
                        request_id,
                        recorded_at_ms,
                        deadline_ms,
                    )?;
                Ok(TranslatedHookRequest::Elicitation {
                    hook_record,
                    permission_record,
                    acp_params,
                })
            }
            "Elicitation" => {
                let (hook_record, permission_record, acp_params) =
                    claude_elicitation_to_acp_records(
                        payload,
                        session_id,
                        runtime_id,
                        request_id,
                        recorded_at_ms,
                        deadline_ms,
                    )?;
                Ok(TranslatedHookRequest::Elicitation {
                    hook_record,
                    permission_record,
                    acp_params,
                })
            }
            other => Err(format!(
                "unsupported Claude synchronous hook event '{other}'"
            )),
        }?;
        Ok(name_hook_subagent(payload, translated))
    }

    fn format_permission_output(
        &self,
        event: &str,
        _original_payload: &Value,
        outcome: &PermissionDecisionOutcome,
    ) -> Option<Value> {
        if event == "PermissionRequest" {
            claude_permission_hook_output(outcome)
        } else {
            None
        }
    }

    fn format_elicitation_output(
        &self,
        event: &str,
        original_payload: &Value,
        outcome: &ElicitationDecisionOutcome,
    ) -> Option<Value> {
        match event {
            "PermissionRequest" | "PreToolUse"
                if is_ask_user_question_payload(original_payload) =>
            {
                claude_ask_user_question_hook_output(event, original_payload, outcome)
            }
            "Elicitation" => match outcome {
                ElicitationDecisionOutcome::Answered {
                    action, content, ..
                } => claude_elicitation_hook_output(action, content.as_ref()),
                ElicitationDecisionOutcome::Cancelled {
                    reason: DecisionCancelReason::Refused,
                    ..
                } => claude_elicitation_hook_output("cancel", None),
                ElicitationDecisionOutcome::Cancelled { .. } => None,
            },
            _ => None,
        }
    }
}

/// Return `true` when `payload` represents Claude Code's built-in `AskUserQuestion` tool.
pub fn is_ask_user_question_payload(payload: &Value) -> bool {
    payload
        .get("tool_name")
        .or_else(|| payload.get("toolName"))
        .and_then(Value::as_str)
        == Some(ASK_USER_QUESTION_TOOL)
}

/// Return Claude Code's verified hook-capability matrix for `mode`.
pub fn claude_hook_capabilities(mode: HarnessMode) -> HarnessHookCapabilities {
    match mode {
        HarnessMode::Headed => {
            let mut entries: Vec<HookCapabilityEntry> = HOOK_EVENTS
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
                    kind: HookKind::Gate,
                    event: "SessionStart".to_string(),
                    support: CapabilitySupport::Native,
                    acp_mapping: AcpMapping::None,
                },
                HookCapabilityEntry {
                    kind: HookKind::Gate,
                    event: "PreToolUse".to_string(),
                    support: CapabilitySupport::Unavailable {
                        reason: "synchronous headed pre-tool gate off until vendor proof"
                            .to_string(),
                    },
                    acp_mapping: AcpMapping::None,
                },
                HookCapabilityEntry {
                    kind: HookKind::Request,
                    event: "PermissionRequest".to_string(),
                    support: CapabilitySupport::Native,
                    acp_mapping: AcpMapping::SessionRequestPermission,
                },
                HookCapabilityEntry {
                    kind: HookKind::Request,
                    event: "Elicitation".to_string(),
                    support: CapabilitySupport::Native,
                    acp_mapping: AcpMapping::ElicitationCreate,
                },
                HookCapabilityEntry {
                    kind: HookKind::Injector,
                    event: "UserPromptSubmit".to_string(),
                    support: CapabilitySupport::Emulated {
                        boundary: "nexus-originated pre-submit input before dispatch".to_string(),
                    },
                    acp_mapping: AcpMapping::None,
                },
                HookCapabilityEntry {
                    kind: HookKind::Transformer,
                    event: "UserPromptSubmit".to_string(),
                    support: CapabilitySupport::Emulated {
                        boundary: "nexus-originated pre-submit input only".to_string(),
                    },
                    acp_mapping: AcpMapping::None,
                },
                HookCapabilityEntry {
                    kind: HookKind::Transformer,
                    event: "PostToolUse".to_string(),
                    support: CapabilitySupport::Impossible,
                    acp_mapping: AcpMapping::None,
                },
            ]);
            HarnessHookCapabilities {
                schema_version: HOOK_CONTRACT_SCHEMA_VERSION,
                harness: "claude".to_string(),
                mode,
                vendor_version: Some(CLAUDE_PINNED_VENDOR_VERSION.to_string()),
                entries,
            }
        }
        HarnessMode::HeadlessAcp => HarnessHookCapabilities {
            schema_version: HOOK_CONTRACT_SCHEMA_VERSION,
            harness: "claude".to_string(),
            mode,
            vendor_version: Some(CLAUDE_PINNED_VENDOR_VERSION.to_string()),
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
                    kind: HookKind::Gate,
                    event: "session/request_permission".to_string(),
                    support: CapabilitySupport::Emulated {
                        boundary: "policy selection over offered permission refusal options"
                            .to_string(),
                    },
                    acp_mapping: AcpMapping::SessionRequestPermission,
                },
                HookCapabilityEntry {
                    kind: HookKind::Injector,
                    event: "session/prompt".to_string(),
                    support: CapabilitySupport::Emulated {
                        boundary: "nexus-owned ACP prompt composition".to_string(),
                    },
                    acp_mapping: AcpMapping::None,
                },
                HookCapabilityEntry {
                    kind: HookKind::Transformer,
                    event: "session/prompt".to_string(),
                    support: CapabilitySupport::Emulated {
                        boundary: "nexus-owned pre-submit ACP prompt content".to_string(),
                    },
                    acp_mapping: AcpMapping::None,
                },
            ],
        },
        HarnessMode::AppServer => HarnessHookCapabilities::unavailable("claude", mode),
    }
}

/// Translate one parsed native [`ClaudeHookRecord`] into a normalized [`HarnessHookRecord`].
///
/// Returns `None` if the record is invalid, missing required provenance (`session_id`, `kind`),
/// or belongs to an event outside the verified [`HOOK_EVENTS`] capture set. Preserves the native
/// byte-offset occurrence identity and keeps metadata body-free (no raw user prompt text).
pub fn claude_hook_record_to_harness_record(
    record: &ClaudeHookRecord,
    runtime_id: &str,
    recorded_at_ms: u64,
) -> Option<HarnessHookRecord> {
    if !record.valid {
        return None;
    }
    let event = record.kind.as_deref()?;
    if !HOOK_EVENTS.contains(&event) {
        return None;
    }
    let session_id = record.session_id.as_deref()?;
    let occurrence_id = match record.prompt_id.as_deref() {
        Some(prompt_id) => {
            format!(
                "claude:{session_id}:{event}:{prompt_id}:{}",
                record.end_offset
            )
        }
        None => format!("claude:{session_id}:{event}:{}", record.end_offset),
    };
    let model_switch = record.model_switch.as_ref().map(|ms| {
        json!({
            "requested": ms.requested,
            "resolved": ms.resolved,
        })
    });
    Some(HarnessHookRecord {
        schema_version: HOOK_CONTRACT_SCHEMA_VERSION,
        occurrence_id,
        harness: "claude".to_string(),
        mode: HarnessMode::Headed,
        kind: HookKind::Listener,
        event: event.to_string(),
        session_id: session_id.to_string(),
        runtime_id: runtime_id.to_string(),
        recorded_at_ms,
        acp_mapping: AcpMapping::SessionUpdate,
        payload: json!({
            "endOffset": record.end_offset,
            "promptId": record.prompt_id,
            "hasPrompt": record.prompt.is_some(),
            "modelSwitch": model_switch,
        }),
    })
}

/// Standard offered permission options for Claude Code `PermissionRequest` hooks.
pub fn claude_permission_options() -> Vec<PermissionOptionSpec> {
    vec![
        PermissionOptionSpec {
            option_id: "allow_once".to_string(),
            name: "Allow".to_string(),
            kind: PermissionOptionKindSpec::AllowOnce,
        },
        PermissionOptionSpec {
            option_id: "reject_once".to_string(),
            name: "Deny".to_string(),
            kind: PermissionOptionKindSpec::RejectOnce,
        },
    ]
}

fn elicitation_action_options() -> Vec<PermissionOptionSpec> {
    vec![
        PermissionOptionSpec {
            option_id: "accept".to_string(),
            name: "Accept".to_string(),
            kind: PermissionOptionKindSpec::AllowOnce,
        },
        PermissionOptionSpec {
            option_id: "decline".to_string(),
            name: "Decline".to_string(),
            kind: PermissionOptionKindSpec::RejectOnce,
        },
        PermissionOptionSpec {
            option_id: "cancel".to_string(),
            name: "Cancel".to_string(),
            kind: PermissionOptionKindSpec::RejectOnce,
        },
    ]
}

/// Translate a Claude Code `PermissionRequest` hook payload into:
/// 1. A strictly body-free [`HarnessHookRecord`] (`T-209` record-first).
/// 2. A body-free [`PermissionRequestRecord`] (`T-118` one-shot responder & audit).
/// 3. Standard ACP v1 `session/request_permission` `params` (zero `_nexus/*` extensions).
pub fn claude_permission_request_to_acp_records(
    payload: &Value,
    session_id: &str,
    runtime_id: &str,
    request_id: &str,
    recorded_at_ms: u64,
    deadline_ms: Option<u64>,
) -> (HarnessHookRecord, PermissionRequestRecord, Value) {
    let tool_name = payload
        .get("tool_name")
        .or_else(|| payload.get("toolName"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .unwrap_or("Tool")
        .to_string();
    let tool_call_id = payload
        .get("tool_use_id")
        .or_else(|| payload.get("toolUseId"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| format!("claude-perm-{request_id}"));
    let tool_input = payload
        .get("tool_input")
        .or_else(|| payload.get("toolInput"));

    let summary_hint = tool_input.and_then(|input| {
        input
            .get("command")
            .or_else(|| input.get("file_path"))
            .or_else(|| input.get("path"))
            .or_else(|| input.get("pattern"))
            .and_then(Value::as_str)
            .map(|s| sanitize_bounded(s, 120))
            .filter(|s| !s.is_empty())
    });
    let title = match summary_hint {
        Some(hint) => sanitize_bounded(&format!("{tool_name}: {hint}"), 160),
        None => format!("Permission required for {tool_name}"),
    };
    let tool_kind = match tool_name.to_ascii_lowercase().as_str() {
        "bash" | "shell" | "run_command" | "command" => "execute",
        "edit" | "write" | "multiedit" | "notebookedit" => "edit",
        "read" | "glob" | "grep" => "read",
        "webfetch" | "websearch" => "fetch",
        _ => "other",
    };

    let options = claude_permission_options();
    let acp_options: Vec<Value> = options
        .iter()
        .map(|opt| {
            let kind = match opt.kind {
                PermissionOptionKindSpec::AllowOnce => "allow_once",
                PermissionOptionKindSpec::AllowAlways => "allow_always",
                PermissionOptionKindSpec::RejectOnce => "reject_once",
                PermissionOptionKindSpec::RejectAlways => "reject_always",
                PermissionOptionKindSpec::Other => "allow_once",
            };
            json!({
                "optionId": opt.option_id,
                "name": opt.name,
                "kind": kind,
            })
        })
        .collect();

    let mut tool_call = Map::new();
    tool_call.insert("toolCallId".into(), Value::String(tool_call_id.clone()));
    tool_call.insert("title".into(), Value::String(title));
    tool_call.insert("kind".into(), Value::String(tool_kind.to_string()));
    tool_call.insert("status".into(), Value::String("pending".to_string()));
    let mut raw_input = match tool_input.filter(|v| !v.is_null()) {
        Some(Value::Object(map)) => map.clone(),
        Some(other) => {
            let mut map = Map::new();
            map.insert("input".into(), other.clone());
            map
        }
        None => Map::new(),
    };
    raw_input
        .entry("tool".to_string())
        .or_insert_with(|| Value::String(tool_name.clone()));
    if let Some(cwd) = payload
        .get("cwd")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        raw_input
            .entry("cwd".to_string())
            .or_insert_with(|| Value::String(cwd.to_string()));
    }
    tool_call.insert("rawInput".into(), Value::Object(raw_input));

    let acp_params = json!({
        "sessionId": session_id,
        "toolCall": Value::Object(tool_call),
        "options": acp_options,
    });

    // Strictly body-free hook record: never persists `tool_input` or raw command text.
    let mut record_payload = json!({
        "requestId": request_id,
        "toolCallId": tool_call_id,
        "toolName": tool_name,
        "optionCount": options.len(),
    });
    if let Some(ms) = deadline_ms {
        record_payload["deadlineMs"] = json!(ms);
    }
    let hook_record = HarnessHookRecord {
        schema_version: HOOK_CONTRACT_SCHEMA_VERSION,
        occurrence_id: format!("claude:{runtime_id}:PermissionRequest:{request_id}"),
        harness: "claude".to_string(),
        mode: HarnessMode::Headed,
        kind: HookKind::Request,
        event: "PermissionRequest".to_string(),
        session_id: session_id.to_string(),
        runtime_id: runtime_id.to_string(),
        recorded_at_ms,
        acp_mapping: AcpMapping::SessionRequestPermission,
        payload: record_payload,
    };

    let perm_record = PermissionRequestRecord {
        request_id: request_id.to_string(),
        session_id: session_id.to_string(),
        runtime_id: runtime_id.to_string(),
        harness: "claude".to_string(),
        mode: HarnessMode::Headed,
        tool_call_id,
        tool_title: Some(tool_name),
        options,
        deadline_ms,
        raw_input: None,
    };

    (hook_record, perm_record, acp_params)
}

/// Translate a Claude Code `AskUserQuestion` hook payload (`PermissionRequest` or `PreToolUse`)
/// into:
/// 1. A strictly body-free [`HarnessHookRecord`] (`T-209` record-first).
/// 2. A body-free [`PermissionRequestRecord`] (`T-118` one-shot responder & audit).
/// 3. Standard ACP v1 `elicitation/create` (`mode: "form"`) `params` conforming strictly to
///    `agent-client-protocol-schema`'s `ElicitationSchema` (`question_0`..`question_3` +
///    optional `question_<n>_other` free-text companion fields).
pub fn claude_ask_user_question_to_acp_records(
    payload: &Value,
    session_id: &str,
    runtime_id: &str,
    request_id: &str,
    recorded_at_ms: u64,
    deadline_ms: Option<u64>,
) -> Result<(HarnessHookRecord, PermissionRequestRecord, Value), String> {
    let tool_input = payload
        .get("tool_input")
        .or_else(|| payload.get("toolInput"))
        .and_then(Value::as_object)
        .ok_or_else(|| "AskUserQuestion requires object tool_input".to_string())?;

    let questions = tool_input
        .get("questions")
        .and_then(Value::as_array)
        .filter(|q| !q.is_empty() && q.len() <= MAX_ASK_QUESTIONS)
        .ok_or_else(|| "AskUserQuestion requires 1..=4 questions".to_string())?;

    let mut properties = Map::new();
    let mut first_question_text: Option<String> = None;

    for (idx, raw_q) in questions.iter().enumerate() {
        let q_obj = raw_q
            .as_object()
            .ok_or_else(|| format!("AskUserQuestion questions[{idx}] must be an object"))?;
        let question_text = q_obj
            .get("question")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                format!("AskUserQuestion questions[{idx}].question must be non-empty")
            })?;
        if first_question_text.is_none() {
            first_question_text = Some(question_text.to_string());
        }
        let header = q_obj
            .get("header")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| format!("Question {}", idx + 1));
        let multi_select = q_obj
            .get("multiSelect")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let q_kind = q_obj
            .get("kind")
            .and_then(Value::as_str)
            .unwrap_or("choice");

        let mut enum_options: Vec<Value> = Vec::new();
        if q_kind != "text" && q_kind != "number" {
            if let Some(opts) = q_obj.get("options").and_then(Value::as_array) {
                for opt in opts.iter().take(MAX_ASK_OPTIONS) {
                    let Some(opt_obj) = opt.as_object() else {
                        continue;
                    };
                    let Some(label) = opt_obj
                        .get("label")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    else {
                        continue;
                    };
                    let mut entry = Map::new();
                    entry.insert("const".into(), Value::String(label.to_string()));
                    entry.insert("title".into(), Value::String(label.to_string()));
                    if let Some(desc) = opt_obj
                        .get("description")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    {
                        entry.insert("_meta".into(), json!({ "description": desc }));
                    }
                    enum_options.push(Value::Object(entry));
                }
            }
        }

        let prop_key = format!("question_{idx}");
        if enum_options.is_empty() {
            properties.insert(
                prop_key,
                json!({
                    "type": "string",
                    "title": header,
                    "description": question_text,
                }),
            );
        } else {
            if multi_select {
                properties.insert(
                    prop_key,
                    json!({
                        "type": "array",
                        "title": header,
                        "description": question_text,
                        "items": {
                            "anyOf": enum_options,
                        },
                    }),
                );
            } else {
                properties.insert(
                    prop_key,
                    json!({
                        "type": "string",
                        "title": header,
                        "description": question_text,
                        "oneOf": enum_options,
                    }),
                );
            }
            properties.insert(
                format!("question_{idx}_other"),
                json!({
                    "type": "string",
                    "title": format!("{header} (Other)"),
                    "description": "Type your own answer...",
                }),
            );
        }
    }

    let heading = tool_input
        .get("title")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let message = heading
        .clone()
        .or(first_question_text)
        .unwrap_or_else(|| "Answer questions".to_string());

    let mut schema = Map::new();
    schema.insert("type".into(), Value::String("object".to_string()));
    if let Some(title) = heading {
        schema.insert("title".into(), Value::String(title));
    }
    schema.insert("properties".into(), Value::Object(properties));

    let tool_call_id = payload
        .get("tool_use_id")
        .or_else(|| payload.get("toolUseId"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    let mut params = Map::new();
    params.insert("sessionId".into(), Value::String(session_id.to_string()));
    if let Some(tcid) = &tool_call_id {
        params.insert("toolCallId".into(), Value::String(tcid.clone()));
    }
    params.insert("mode".into(), Value::String("form".to_string()));
    params.insert("message".into(), Value::String(message));
    params.insert("requestedSchema".into(), Value::Object(schema));

    // Strictly body-free hook record: never persists question text, headers, or option labels.
    let mut record_payload = json!({
        "requestId": request_id,
        "toolName": ASK_USER_QUESTION_TOOL,
        "questionCount": questions.len(),
    });
    if let Some(ms) = deadline_ms {
        record_payload["deadlineMs"] = json!(ms);
    }
    let hook_record = HarnessHookRecord {
        schema_version: HOOK_CONTRACT_SCHEMA_VERSION,
        occurrence_id: format!("claude:{runtime_id}:{ASK_USER_QUESTION_TOOL}:{request_id}"),
        harness: "claude".to_string(),
        mode: HarnessMode::Headed,
        kind: HookKind::Request,
        event: ASK_USER_QUESTION_TOOL.to_string(),
        session_id: session_id.to_string(),
        runtime_id: runtime_id.to_string(),
        recorded_at_ms,
        acp_mapping: AcpMapping::ElicitationCreate,
        payload: record_payload,
    };

    let perm_record = PermissionRequestRecord {
        request_id: request_id.to_string(),
        session_id: session_id.to_string(),
        runtime_id: runtime_id.to_string(),
        harness: "claude".to_string(),
        mode: HarnessMode::Headed,
        tool_call_id: tool_call_id.unwrap_or_else(|| format!("claude-ask-{request_id}")),
        tool_title: Some(ASK_USER_QUESTION_TOOL.to_string()),
        options: elicitation_action_options(),
        deadline_ms,
        raw_input: None,
    };

    Ok((hook_record, perm_record, Value::Object(params)))
}

/// Format an [`ElicitationDecisionOutcome`] for a Claude Code `AskUserQuestion` hook
/// (`PermissionRequest` or `PreToolUse`) into exact `hookSpecificOutput` JSON with
/// `updatedInput.answers`, or `None` for fail-closed empty-stdout terminal fallback.
pub fn claude_ask_user_question_hook_output(
    event: &str,
    original_payload: &Value,
    outcome: &ElicitationDecisionOutcome,
) -> Option<Value> {
    match outcome {
        ElicitationDecisionOutcome::Answered {
            action, content, ..
        } if action == "accept" => {
            let content_map = content.as_ref()?.as_object()?;
            let tool_input = original_payload
                .get("tool_input")
                .or_else(|| original_payload.get("toolInput"))
                .and_then(Value::as_object)?;
            let questions = tool_input.get("questions").and_then(Value::as_array)?;

            let mut answers = Map::new();
            for (idx, raw_q) in questions.iter().enumerate() {
                let Some(q_obj) = raw_q.as_object() else {
                    continue;
                };
                let Some(question_text) = q_obj
                    .get("question")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                else {
                    continue;
                };
                let multi_select = q_obj
                    .get("multiSelect")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let idx_key = format!("question_{idx}");
                let other_key = format!("question_{idx}_other");
                let alt_key = format!("q{}", idx + 1);
                let explicit_id = q_obj.get("id").and_then(Value::as_str);

                let primary_val = content_map
                    .get(&idx_key)
                    .or_else(|| content_map.get(question_text))
                    .or_else(|| explicit_id.and_then(|id| content_map.get(id)))
                    .or_else(|| content_map.get(&alt_key));
                let other_val = content_map
                    .get(&other_key)
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty());

                let resolved = if multi_select {
                    let mut parts: Vec<String> = Vec::new();
                    if let Some(val) = primary_val {
                        match val {
                            Value::Array(arr) => {
                                for item in arr {
                                    if let Some(s) =
                                        item.as_str().map(str::trim).filter(|s| !s.is_empty())
                                    {
                                        parts.push(s.to_string());
                                    }
                                }
                            }
                            Value::String(s) => {
                                let trimmed = s.trim();
                                if !trimmed.is_empty() {
                                    parts.push(trimmed.to_string());
                                }
                            }
                            _ => {}
                        }
                    }
                    if let Some(other) = other_val {
                        parts.push(other.to_string());
                    }
                    if parts.is_empty() {
                        None
                    } else {
                        Some(parts.join(", "))
                    }
                } else if let Some(other) = other_val {
                    Some(other.to_string())
                } else {
                    primary_val.and_then(|val| match val {
                        Value::String(s) => {
                            let trimmed = s.trim();
                            (!trimmed.is_empty()).then(|| trimmed.to_string())
                        }
                        Value::Array(arr) => {
                            let parts: Vec<&str> = arr
                                .iter()
                                .filter_map(|v| v.as_str().map(str::trim).filter(|s| !s.is_empty()))
                                .collect();
                            (!parts.is_empty()).then(|| parts.join(", "))
                        }
                        _ => None,
                    })
                };

                if let Some(answer) = resolved {
                    answers.insert(question_text.to_string(), Value::String(answer));
                }
            }

            // Fail closed: never allow AskUserQuestion with empty answers (`answers: {}`).
            if answers.is_empty() {
                return None;
            }

            let mut updated_input = tool_input.clone();
            updated_input.insert("answers".into(), Value::Object(answers));

            if event == "PreToolUse" {
                Some(json!({
                    "hookSpecificOutput": {
                        "hookEventName": "PreToolUse",
                        "permissionDecision": "allow",
                        "updatedInput": Value::Object(updated_input),
                    }
                }))
            } else {
                Some(json!({
                    "hookSpecificOutput": {
                        "hookEventName": "PermissionRequest",
                        "decision": {
                            "behavior": "allow",
                            "updatedInput": Value::Object(updated_input),
                        }
                    }
                }))
            }
        }
        ElicitationDecisionOutcome::Answered { action, .. }
            if action == "decline" || action == "cancel" =>
        {
            if event == "PreToolUse" {
                Some(json!({
                    "hookSpecificOutput": {
                        "hookEventName": "PreToolUse",
                        "permissionDecision": "deny",
                        "permissionDecisionReason": "Cancelled in Lens",
                    }
                }))
            } else {
                Some(json!({
                    "hookSpecificOutput": {
                        "hookEventName": "PermissionRequest",
                        "decision": {
                            "behavior": "deny",
                            "message": "Cancelled in Lens",
                        }
                    }
                }))
            }
        }
        ElicitationDecisionOutcome::Cancelled {
            reason: DecisionCancelReason::Refused,
            ..
        } => {
            if event == "PreToolUse" {
                Some(json!({
                    "hookSpecificOutput": {
                        "hookEventName": "PreToolUse",
                        "permissionDecision": "deny",
                        "permissionDecisionReason": "Cancelled in Lens",
                    }
                }))
            } else {
                Some(json!({
                    "hookSpecificOutput": {
                        "hookEventName": "PermissionRequest",
                        "decision": {
                            "behavior": "deny",
                            "message": "Cancelled in Lens",
                        }
                    }
                }))
            }
        }
        _ => None,
    }
}

/// Translate a Claude Code `Elicitation` hook payload (`mode: "form"` or `"url"`) into:
/// 1. A strictly body-free [`HarnessHookRecord`] (`T-209` record-first).
/// 2. A body-free [`PermissionRequestRecord`] (`T-118` one-shot responder & audit).
/// 3. Standard ACP v1 `elicitation/create` `params` (zero `_nexus/*` extensions).
pub fn claude_elicitation_to_acp_records(
    payload: &Value,
    session_id: &str,
    runtime_id: &str,
    request_id: &str,
    recorded_at_ms: u64,
    deadline_ms: Option<u64>,
) -> Result<(HarnessHookRecord, PermissionRequestRecord, Value), String> {
    let mode = payload
        .get("mode")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| {
            if payload
                .get("url")
                .and_then(Value::as_str)
                .is_some_and(|s| !s.is_empty())
            {
                "url"
            } else {
                "form"
            }
        });

    let message = payload
        .get("message")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .unwrap_or("Input required")
        .to_string();

    let tool_call_id = payload
        .get("tool_use_id")
        .or_else(|| payload.get("toolCallId"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    let mcp_server_name = payload
        .get("mcp_server_name")
        .or_else(|| payload.get("mcpServerName"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    let mut params = Map::new();
    params.insert("sessionId".into(), Value::String(session_id.to_string()));
    if let Some(tcid) = &tool_call_id {
        params.insert("toolCallId".into(), Value::String(tcid.clone()));
    }
    params.insert("message".into(), Value::String(message));

    let (has_schema, has_url) = match mode {
        "form" => {
            let mut schema = payload
                .get("requested_schema")
                .or_else(|| payload.get("requestedSchema"))
                .cloned()
                .filter(|v| v.is_object())
                .unwrap_or_else(|| json!({ "type": "object", "properties": {} }));
            if let Some(obj) = schema.as_object_mut() {
                obj.entry("type".to_string())
                    .or_insert_with(|| Value::String("object".to_string()));
                obj.entry("properties".to_string())
                    .or_insert_with(|| Value::Object(Map::new()));
            }
            params.insert("mode".into(), Value::String("form".to_string()));
            params.insert("requestedSchema".into(), schema);
            (true, false)
        }
        "url" => {
            let url = payload
                .get("url")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| "url elicitation requires non-empty url".to_string())?;
            let elicitation_id = payload
                .get("elicitation_id")
                .or_else(|| payload.get("elicitationId"))
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .unwrap_or(request_id);
            params.insert("mode".into(), Value::String("url".to_string()));
            params.insert("url".into(), Value::String(url.to_string()));
            params.insert(
                "elicitationId".into(),
                Value::String(elicitation_id.to_string()),
            );
            (false, true)
        }
        other => {
            return Err(format!("unsupported elicitation mode '{other}'"));
        }
    };

    let mut record_payload = json!({
        "requestId": request_id,
        "mode": mode,
        "mcpServerName": mcp_server_name,
        "hasSchema": has_schema,
        "hasUrl": has_url,
    });
    if let Some(ms) = deadline_ms {
        record_payload["deadlineMs"] = json!(ms);
    }
    let hook_record = HarnessHookRecord {
        schema_version: HOOK_CONTRACT_SCHEMA_VERSION,
        occurrence_id: format!("claude:{runtime_id}:Elicitation:{request_id}"),
        harness: "claude".to_string(),
        mode: HarnessMode::Headed,
        kind: HookKind::Request,
        event: "Elicitation".to_string(),
        session_id: session_id.to_string(),
        runtime_id: runtime_id.to_string(),
        recorded_at_ms,
        acp_mapping: AcpMapping::ElicitationCreate,
        payload: record_payload,
    };

    let perm_record = PermissionRequestRecord {
        request_id: request_id.to_string(),
        session_id: session_id.to_string(),
        runtime_id: runtime_id.to_string(),
        harness: "claude".to_string(),
        mode: HarnessMode::Headed,
        tool_call_id: tool_call_id.unwrap_or_else(|| format!("claude-elicit-{request_id}")),
        tool_title: Some(format!("Elicitation:{mode}")),
        options: elicitation_action_options(),
        deadline_ms,
        raw_input: None,
    };

    Ok((hook_record, perm_record, Value::Object(params)))
}

/// Format a [`PermissionDecisionOutcome`] into Claude Code's exact `PermissionRequest`
/// `hookSpecificOutput` JSON, or `None` for empty-stdout terminal fallback (timeout/dismissed).
pub fn claude_permission_hook_output(outcome: &PermissionDecisionOutcome) -> Option<Value> {
    match outcome {
        PermissionDecisionOutcome::Selected { option_id, .. }
            if option_id == "allow_once" || option_id == "allow_always" =>
        {
            Some(json!({
                "hookSpecificOutput": {
                    "hookEventName": "PermissionRequest",
                    "decision": {
                        "behavior": "allow"
                    }
                }
            }))
        }
        PermissionDecisionOutcome::Selected { .. }
        | PermissionDecisionOutcome::Cancelled {
            reason: DecisionCancelReason::Refused,
            ..
        } => Some(json!({
            "hookSpecificOutput": {
                "hookEventName": "PermissionRequest",
                "decision": {
                    "behavior": "deny",
                    "message": "Denied in Lens"
                }
            }
        })),
        PermissionDecisionOutcome::Cancelled { .. } => None,
    }
}

/// Format an elicitation reply into Claude Code's exact `Elicitation` `hookSpecificOutput` JSON.
pub fn claude_elicitation_hook_output(action: &str, content: Option<&Value>) -> Option<Value> {
    match action {
        "accept" => {
            let mut hso = Map::new();
            hso.insert(
                "hookEventName".into(),
                Value::String("Elicitation".to_string()),
            );
            hso.insert("action".into(), Value::String("accept".to_string()));
            if let Some(c) = content.filter(|v| !v.is_null()) {
                hso.insert("content".into(), c.clone());
            }
            Some(json!({ "hookSpecificOutput": Value::Object(hso) }))
        }
        "decline" => Some(json!({
            "hookSpecificOutput": {
                "hookEventName": "Elicitation",
                "action": "decline"
            }
        })),
        "cancel" => Some(json!({
            "hookSpecificOutput": {
                "hookEventName": "Elicitation",
                "action": "cancel"
            }
        })),
        _ => None,
    }
}

fn sanitize_bounded(raw: &str, max_chars: usize) -> String {
    let mut out = String::new();
    let mut last_was_space = false;
    for ch in raw.trim().chars() {
        if ch.is_control() {
            continue;
        }
        if ch.is_whitespace() {
            if !last_was_space {
                out.push(' ');
                last_was_space = true;
            }
        } else {
            out.push(ch);
            last_was_space = false;
        }
        if out.chars().count() >= max_chars {
            break;
        }
    }
    out.trim().to_string()
}
