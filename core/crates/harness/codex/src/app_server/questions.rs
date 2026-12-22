//! Codex `item/tool/requestUserInput` as a standard ACP v1 `elicitation/create` form (T-465).
//!
//! The synchronous Codex question is translated into the same form schema Claude's
//! `AskUserQuestion` uses (`question_<n>`, `oneOf` enum options with `_meta.description`, an
//! optional `question_<n>_other` free-text companion, `_meta.isSecret`), put to the operator
//! through an [`ElicitationBrokerPort`], and the operator's answer is mapped back to the native
//! `{ answers: { <id>: { answers: [...] } } }` response.
//!
//! Fail-closed rules (fail-closed invariant): an explicit operator decline or cancel answers natively
//! with `{ answers: {} }`; a remote deadline expiry, dismissal or retirement writes nothing, so the
//! native request stays with the local TUI. Records are body-free: question text, headers, option
//! labels and answers never reach hook records, permission records or logs.

use std::sync::Arc;
use std::time::Instant;

use nexus_contracts::hook_decisions::NativeResolutionEvidence;
use nexus_harness_core::{
    AcpMapping, DecisionCancelReason, DecisionLifecycleState, ElicitationBrokerPort,
    ElicitationDecisionOutcome, HarnessHookRecord, HarnessMode, HookKind, HookPortError,
    HookRecordPort, NativeElicitationResolution, NativeElicitationSignal, OperatorInputObservation,
    OperatorInputProbe, PermissionOptionKindSpec, PermissionOptionSpec, PermissionRequestRecord,
    HOOK_CONTRACT_SCHEMA_VERSION,
};
use serde_json::{json, Map, Value};
use tokio_util::sync::CancellationToken;

use super::hooks::{append_hook_record_best_effort, codex_elicitation_settled_record, now_ms};
use super::jsonrpc::CodexRpcError;
use super::protocol::method;

/// Operator question port for a Codex launch (T-465): the broker plus the agent identity. Each
/// forwarder binding derives its [`CodexQuestionConfig`] (runtime id, deadline, a fresh
/// revocation token) from it.
#[derive(Clone)]
pub struct QuestionPort {
    pub broker: Arc<dyn ElicitationBrokerPort>,
    pub agent_id: String,
    /// Key-only observations for this runtime's terminal, when available.
    pub operator_input: Option<OperatorInputProbe>,
}

impl QuestionPort {
    pub fn config_for(&self, session: &nexus_contracts::ids::SessionId) -> CodexQuestionConfig {
        CodexQuestionConfig {
            broker: self.broker.clone(),
            agent_id: self.agent_id.clone(),
            runtime_id: session.0.clone(),
            deadline_ms: None,
            revocation: CancellationToken::new(),
            operator_input: self.operator_input.clone(),
        }
    }
}

/// Operator question wiring for one Codex forwarder (T-465).
#[derive(Clone)]
pub struct CodexQuestionConfig {
    /// Decision port that opens the Lens form and enforces any optional deadline.
    pub broker: Arc<dyn ElicitationBrokerPort>,
    /// Nexus agent the offer is attributed to.
    pub agent_id: String,
    /// Runtime identity Lens replies must match.
    pub runtime_id: String,
    /// Optional remote offer deadline (`None` = untimed, waiting until answered, declined,
    /// retired, or resolved natively in the TUI).
    pub deadline_ms: Option<u64>,
    /// Cancelled when this runtime is retired: no question opens and no answer is written after.
    pub revocation: CancellationToken,
    /// See [`QuestionPort::operator_input`].
    pub operator_input: Option<OperatorInputProbe>,
}

impl CodexQuestionConfig {
    /// Construct an untimed question configuration (`deadline_ms: None`).
    pub fn new(
        broker: Arc<dyn ElicitationBrokerPort>,
        agent_id: impl Into<String>,
        runtime_id: impl Into<String>,
    ) -> Self {
        Self {
            broker,
            agent_id: agent_id.into(),
            runtime_id: runtime_id.into(),
            deadline_ms: None,
            revocation: CancellationToken::new(),
            operator_input: None,
        }
    }

    /// Override the remote offer deadline in milliseconds.
    pub fn with_deadline_ms(mut self, deadline_ms: u64) -> Self {
        self.deadline_ms = Some(deadline_ms.max(1));
        self
    }

    /// Explicitly set or clear the remote offer deadline in milliseconds.
    pub fn with_optional_deadline_ms(mut self, deadline_ms: Option<u64>) -> Self {
        self.deadline_ms = deadline_ms.map(|ms| ms.max(1));
        self
    }

    /// Attach a runtime revocation token.
    pub fn with_revocation(mut self, revocation: CancellationToken) -> Self {
        self.revocation = revocation;
        self
    }
}

fn non_empty<'a>(value: Option<&'a Value>) -> Option<&'a str> {
    value
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

fn questions_of(params: &Value) -> Result<&Vec<Value>, String> {
    params
        .get("questions")
        .and_then(Value::as_array)
        .filter(|q| !q.is_empty())
        .ok_or_else(|| "requestUserInput carries no questions".to_string())
}

fn action_options() -> Vec<PermissionOptionSpec> {
    [
        ("accept", "Accept", PermissionOptionKindSpec::AllowOnce),
        ("decline", "Decline", PermissionOptionKindSpec::RejectOnce),
        ("cancel", "Cancel", PermissionOptionKindSpec::RejectOnce),
    ]
    .into_iter()
    .map(|(id, name, kind)| PermissionOptionSpec {
        option_id: id.to_string(),
        name: name.to_string(),
        kind,
    })
    .collect()
}

/// Translate one native `item/tool/requestUserInput` into a body-free hook record, a body-free
/// permission record (offered actions `accept`/`decline`/`cancel`) and standard ACP v1
/// `elicitation/create` form params.
pub fn codex_request_user_input_to_acp_records(
    params: &Value,
    session_id: &str,
    runtime_id: &str,
    request_id: &str,
    recorded_at_ms: u64,
    deadline_ms: Option<u64>,
) -> Result<(HarnessHookRecord, PermissionRequestRecord, Value), String> {
    let questions = questions_of(params)?;
    let mut properties = Map::new();
    let mut has_secret = false;
    let mut first_header: Option<String> = None;
    for (idx, raw) in questions.iter().enumerate() {
        let q = raw
            .as_object()
            .ok_or_else(|| format!("question {idx} is not an object"))?;
        non_empty(q.get("id")).ok_or_else(|| format!("question {idx} has no id"))?;
        let question =
            non_empty(q.get("question")).ok_or_else(|| format!("question {idx} has no text"))?;
        let header = non_empty(q.get("header")).unwrap_or(question);
        first_header.get_or_insert_with(|| header.to_string());
        let is_other = q.get("isOther").and_then(Value::as_bool).unwrap_or(false);
        let is_secret = q.get("isSecret").and_then(Value::as_bool).unwrap_or(false);
        has_secret |= is_secret;

        let mut enum_options = Vec::new();
        if let Some(options) = q.get("options").and_then(Value::as_array) {
            for option in options {
                let Some(label) = non_empty(option.get("label")) else {
                    continue;
                };
                let mut entry = Map::new();
                entry.insert("const".into(), json!(label));
                entry.insert("title".into(), json!(label));
                if let Some(desc) = non_empty(option.get("description")) {
                    entry.insert("_meta".into(), json!({ "description": desc }));
                }
                enum_options.push(Value::Object(entry));
            }
        }

        let mut prop = Map::new();
        prop.insert("type".into(), json!("string"));
        prop.insert("title".into(), json!(header));
        prop.insert("description".into(), json!(question));
        if let Some(first) = enum_options.first() {
            prop.insert("default".into(), first["const"].clone());
            prop.insert("oneOf".into(), Value::Array(enum_options.clone()));
        }
        if is_secret {
            prop.insert("_meta".into(), json!({ "isSecret": true }));
        }
        properties.insert(format!("question_{idx}"), Value::Object(prop));
        if is_other {
            let mut other = json!({
                "type": "string",
                "title": format!("{header} (Other)"),
                "description": "Type your own answer...",
            });
            if is_secret {
                other["_meta"] = json!({ "isSecret": true });
            }
            properties.insert(format!("question_{idx}_other"), other);
        }
    }

    let item_id = non_empty(params.get("itemId"))
        .map(str::to_string)
        .unwrap_or_else(|| format!("codex-question-{request_id}"));
    let mut acp = Map::new();
    acp.insert("sessionId".into(), json!(session_id));
    acp.insert("toolCallId".into(), json!(item_id));
    acp.insert("mode".into(), json!("form"));
    acp.insert(
        "message".into(),
        json!(first_header.unwrap_or_else(|| "Answer questions".to_string())),
    );
    acp.insert(
        "requestedSchema".into(),
        json!({ "type": "object", "properties": Value::Object(properties) }),
    );

    // Strictly body-free: counts, flags, and Codex thread provenance only.
    let mut record_payload = json!({
        "requestId": request_id,
        "questionCount": questions.len(),
        "hasSecretQuestion": has_secret,
    });
    if let Some(thread_id) = non_empty(params.get("threadId")) {
        record_payload["threadId"] = json!(thread_id);
    }
    if let Some(turn_id) = non_empty(params.get("turnId")) {
        record_payload["turnId"] = json!(turn_id);
    }
    if let Some(ms) = deadline_ms {
        record_payload["deadlineMs"] = json!(ms);
    }
    let hook_record = HarnessHookRecord {
        schema_version: HOOK_CONTRACT_SCHEMA_VERSION,
        occurrence_id: format!(
            "codex:{runtime_id}:{}:{request_id}",
            method::TOOL_REQUEST_USER_INPUT
        ),
        harness: "codex".to_string(),
        mode: HarnessMode::AppServer,
        kind: HookKind::Request,
        event: method::TOOL_REQUEST_USER_INPUT.to_string(),
        session_id: session_id.to_string(),
        runtime_id: runtime_id.to_string(),
        recorded_at_ms,
        acp_mapping: AcpMapping::ElicitationCreate,
        payload: record_payload,
    };
    let permission_record = PermissionRequestRecord {
        request_id: request_id.to_string(),
        session_id: session_id.to_string(),
        runtime_id: runtime_id.to_string(),
        harness: "codex".to_string(),
        mode: HarnessMode::AppServer,
        tool_call_id: item_id,
        tool_title: Some(method::TOOL_REQUEST_USER_INPUT.to_string()),
        options: action_options(),
        deadline_ms,
        raw_input: None,
    };
    Ok((hook_record, permission_record, Value::Object(acp)))
}

/// The non-blank answer text in a form value: a string, or an array of strings. Any other JSON
/// type is invalid (`Err`); blank text is no answer (`Ok(empty)`).
fn answer_strings(value: &Value) -> Result<Vec<String>, ()> {
    match value {
        Value::String(s) => Ok((!s.trim().is_empty())
            .then(|| vec![s.clone()])
            .unwrap_or_default()),
        Value::Array(items) => items
            .iter()
            .map(|item| item.as_str().ok_or(()))
            .filter(|item| item.map_or(true, |s| !s.trim().is_empty()))
            .map(|item| item.map(str::to_string))
            .collect(),
        Value::Null => Ok(Vec::new()),
        _ => Err(()),
    }
}

/// The labels a native question offers as choices (empty when it is free text only).
fn option_labels(q: &Value) -> Vec<&str> {
    q.get("options")
        .and_then(Value::as_array)
        .map(|opts| {
            opts.iter()
                .filter_map(|o| o.get("label").and_then(Value::as_str))
                .collect()
        })
        .unwrap_or_default()
}

/// Map accepted form content onto native answers, refusing (`None`) anything the native
/// question did not offer: a field that does not exist, an Other answer when `isOther` is off,
/// a choice outside the offered options, or a non-string value.
fn accepted_answers(questions: &[Value], content: Option<&Map<String, Value>>) -> Option<Value> {
    let empty = Map::new();
    let content = content.unwrap_or(&empty);
    let known = |key: &str| {
        (0..questions.len()).any(|idx| {
            key == format!("question_{idx}")
                || (key == format!("question_{idx}_other")
                    && questions[idx].get("isOther").and_then(Value::as_bool) == Some(true))
        })
    };
    if content.keys().any(|key| !known(key)) {
        return None;
    }
    let mut answers = Map::new();
    for (idx, q) in questions.iter().enumerate() {
        let Some(id) = non_empty(q.get("id")) else {
            continue;
        };
        let other = match content.get(&format!("question_{idx}_other")) {
            Some(value) => answer_strings(value).ok()?,
            None => Vec::new(),
        };
        let chosen = match content.get(&format!("question_{idx}")) {
            Some(value) => answer_strings(value).ok()?,
            None => Vec::new(),
        };
        let labels = option_labels(q);
        if !labels.is_empty() && chosen.iter().any(|c| !labels.contains(&c.as_str())) {
            return None;
        }
        let values = if other.is_empty() { chosen } else { other };
        if !values.is_empty() {
            answers.insert(id.to_string(), json!({ "answers": values }));
        }
    }
    Some(json!({ "answers": Value::Object(answers) }))
}

/// Native response for the operator's outcome: `Some({ answers: {...} })` on a valid accept (a
/// non-empty offered `question_<n>_other` overrides the choice; content the question did not
/// offer writes nothing), `Some({ answers: {} })` on an explicit
/// decline or cancel, and `None` (write nothing) for a timeout, dismissal or any other
/// cancellation.
pub fn codex_request_user_input_response(
    params: &Value,
    outcome: &ElicitationDecisionOutcome,
) -> Option<Value> {
    match outcome {
        ElicitationDecisionOutcome::Answered {
            action, content, ..
        } if action == "accept" => {
            let questions = questions_of(params).ok()?;
            accepted_answers(questions, content.as_ref().and_then(Value::as_object))
        }
        ElicitationDecisionOutcome::Answered { action, .. }
            if action == "decline" || action == "cancel" =>
        {
            Some(json!({ "answers": {} }))
        }
        _ => None,
    }
}

/// Remote-offer wait grace beyond the broker's own deadline enforcement.
const QUESTION_PORT_GRACE: std::time::Duration = std::time::Duration::from_secs(5);

static QUESTION_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Per-forwarder question bookkeeping: admitted native question requests by JSON-RPC id, from
/// admission (in notification order) until their answer returns.
#[derive(Clone)]
pub(crate) struct QuestionRelay {
    config: CodexQuestionConfig,
    hook_records: Option<Arc<dyn HookRecordPort>>,
    admitted: Arc<std::sync::Mutex<std::collections::HashMap<String, Admitted>>>,
}

struct AnsweredQuestion {
    response: Option<Value>,
    permission_record: PermissionRequestRecord,
    outcome: ElicitationDecisionOutcome,
}

#[derive(Clone)]
struct Admitted {
    request_id: String,
    resolved: NativeElicitationSignal,
    native_wake: Arc<tokio::sync::Notify>,
    asked_at: Instant,
    input_at_ask: OperatorInputObservation,
}

/// Retires the offer when the wait is dropped (runtime retired, forwarder aborted) or revoked
/// without an operator answer. A native resolution is reported to the broker by
/// [`QuestionRelay::resolved_elsewhere`] instead.
struct RetireOnDrop {
    broker: Arc<dyn ElicitationBrokerPort>,
    request_id: String,
    resolved: NativeElicitationSignal,
    armed: bool,
}

impl Drop for RetireOnDrop {
    fn drop(&mut self) {
        if !self.armed || self.resolved.lock().unwrap().is_some() {
            return;
        }
        let settled = self.broker.retire_offer(&self.request_id);
        tracing::info!(
            target: "nexus::codex_questions",
            request_id = %self.request_id,
            settled,
            "codex question wait dropped; remote offer retired without an answer"
        );
    }
}

impl QuestionRelay {
    pub(crate) fn new(
        config: CodexQuestionConfig,
        hook_records: Option<Arc<dyn HookRecordPort>>,
    ) -> Self {
        QuestionRelay {
            config,
            hook_records,
            admitted: Arc::default(),
        }
    }

    fn forget(&self, key: &str, admitted: &Admitted) {
        let mut offers = self.admitted.lock().unwrap();
        if offers
            .get(key)
            .is_some_and(|current| Arc::ptr_eq(&current.resolved, &admitted.resolved))
        {
            offers.remove(key);
        }
    }

    fn observe_input(&self) -> OperatorInputObservation {
        self.config
            .operator_input
            .as_ref()
            .map_or(OperatorInputObservation::Unavailable, |probe| {
                probe(&self.config.runtime_id)
            })
    }

    /// Handle one native `item/tool/requestUserInput`. `on_main_thread` is the forwarder's
    /// ownership decision: a question outside the bound main thread is answered with no answers
    /// and never reaches the parent's operator.
    pub(crate) fn dispatch(
        &self,
        tasks: &mut tokio::task::JoinSet<()>,
        session: &nexus_contracts::ids::SessionId,
        client: &Arc<super::client::CodexAppServerClient>,
        on_main_thread: bool,
        id: Value,
        params: &Value,
    ) {
        if self.config.revocation.is_cancelled() {
            // A retired runtime neither opens nor answers anything.
            return;
        }
        let client = client.clone();
        if !on_main_thread {
            tracing::warn!(
                target: "nexus::codex_questions",
                session = %session,
                "codex question outside the bound main thread answered empty; never put to the parent's operator"
            );
            tasks.spawn(async move {
                if let Err(e) = client.respond(id, json!({ "answers": {} })).await {
                    tracing::warn!("codex forwarder: respond failed: {e}");
                }
            });
            return;
        }

        // Admit synchronously, in notification order, before the answer task exists.
        let key = id.to_string();
        let seq = QUESTION_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
        let input_at_ask = self.observe_input();
        let admitted = Admitted {
            request_id: format!(
                "codex-q:{}:{}:{seq}",
                self.config.runtime_id,
                key.trim_matches('"')
            ),
            resolved: Arc::default(),
            native_wake: Arc::default(),
            asked_at: tokio::time::Instant::now().into_std(),
            input_at_ask,
        };
        self.admitted
            .lock()
            .unwrap()
            .insert(key.clone(), admitted.clone());

        let relay = self.clone();
        let session = session.clone();
        let params = params.clone();
        tasks.spawn(async move {
            if let Some(answered) = relay.answer(&session, &key, &admitted, &params).await {
                let mut settled_outcome = answered.outcome;
                let (state, responded) = if let Some(response) = answered.response {
                    let result = client
                        .respond_with_admission(id, response, |submit| {
                            let resolved = admitted.resolved.lock().unwrap();
                            if resolved.is_some() || relay.config.revocation.is_cancelled() {
                                return Err(CodexRpcError::NotAdmitted(
                                    "question resolved or retired",
                                ));
                            }
                            submit()
                        })
                        .await;
                    match result {
                        Ok(()) => (DecisionLifecycleState::ResponseWrittenLocally, true),
                        Err(CodexRpcError::NotAdmitted(_)) => {
                            let resolved_natively = admitted.resolved.lock().unwrap().is_some();
                            settled_outcome = if resolved_natively {
                                ElicitationDecisionOutcome::Cancelled {
                                    reason: DecisionCancelReason::Dismissed,
                                    answered_by: "native:tui".to_string(),
                                }
                            } else {
                                ElicitationDecisionOutcome::Cancelled {
                                    reason: DecisionCancelReason::Disconnected,
                                    answered_by: "system:revoked".to_string(),
                                }
                            };
                            (DecisionLifecycleState::RetiredUnattributed, false)
                        }
                        Err(e) => {
                            tracing::warn!("codex forwarder: respond failed: {e}");
                            (DecisionLifecycleState::DeliveryUnknown, false)
                        }
                    }
                } else {
                    (DecisionLifecycleState::RetiredUnattributed, false)
                };
                if let Some(rec_port) = relay.hook_records.as_ref() {
                    let settled = codex_elicitation_settled_record(
                        &params,
                        &answered.permission_record,
                        &settled_outcome,
                        state,
                        responded,
                        now_ms(),
                    );
                    append_hook_record_best_effort(rec_port, settled, "codex elicitation settled")
                        .await;
                }
            }
            relay.forget(&key, &admitted);
        });
    }

    async fn answer(
        &self,
        session: &nexus_contracts::ids::SessionId,
        _key: &str,
        admitted: &Admitted,
        params: &Value,
    ) -> Option<AnsweredQuestion> {
        let cfg = &self.config;
        let resolved = || admitted.resolved.lock().unwrap().is_some();
        if resolved() || cfg.revocation.is_cancelled() {
            return None;
        }
        let effective_deadline_ms = cfg.deadline_ms.map(|ms| ms.max(1));
        let (hook_record, permission_record, acp_params) =
            match codex_request_user_input_to_acp_records(
                params,
                &session.0,
                &cfg.runtime_id,
                &admitted.request_id,
                now_ms(),
                effective_deadline_ms,
            ) {
                Ok(records) => records,
                Err(error) => {
                    // Left with the local TUI; nothing is invented.
                    tracing::warn!(
                        target: "nexus::codex_questions",
                        session = %session,
                        %error,
                        "codex question could not be translated; left to the local TUI"
                    );
                    return None;
                }
            };
        let perm_for_audit = permission_record.clone();
        let request = nexus_harness_core::ElicitationRequestRecord {
            hook_record,
            permission_record,
            acp_params,
            agent_id: cfg.agent_id.clone(),
        };
        let mut guard = RetireOnDrop {
            broker: cfg.broker.clone(),
            request_id: admitted.request_id.clone(),
            resolved: admitted.resolved.clone(),
            armed: true,
        };
        let decision = cfg
            .broker
            .request_elicitation_unless_resolved(request, admitted.resolved.clone());
        let outcome = tokio::select! {
            biased;
            outcome = async {
                match effective_deadline_ms {
                    Some(ms) => {
                        let wait = std::time::Duration::from_millis(ms)
                            .saturating_add(QUESTION_PORT_GRACE);
                        tokio::time::timeout(wait, decision).await.map_err(|_| ())
                    }
                    None => Ok(decision.await),
                }
            } => Some(outcome),
            _ = admitted.native_wake.notified() => None,
            _ = cfg.revocation.cancelled() => None,
        };
        if outcome.is_some() {
            guard.armed = false;
        }
        drop(guard);
        if resolved() {
            tracing::info!(
                target: "nexus::codex_questions",
                session = %session,
                request_id = %admitted.request_id,
                "codex question resolved natively; no response written"
            );
            return Some(AnsweredQuestion {
                response: None,
                permission_record: perm_for_audit,
                outcome: ElicitationDecisionOutcome::Cancelled {
                    reason: DecisionCancelReason::Dismissed,
                    answered_by: "native:tui".to_string(),
                },
            });
        }
        if cfg.revocation.is_cancelled() {
            tracing::info!(
                target: "nexus::codex_questions",
                session = %session,
                request_id = %admitted.request_id,
                "codex question runtime retired; no response written"
            );
            return Some(AnsweredQuestion {
                response: None,
                permission_record: perm_for_audit,
                outcome: ElicitationDecisionOutcome::Cancelled {
                    reason: DecisionCancelReason::Disconnected,
                    answered_by: "system:revoked".to_string(),
                },
            });
        }
        match outcome? {
            Ok(Ok(outcome)) => {
                let response = codex_request_user_input_response(params, &outcome);
                tracing::info!(
                    target: "nexus::codex_questions",
                    session = %session,
                    request_id = %admitted.request_id,
                    responded = response.is_some(),
                    "codex question settled"
                );
                Some(AnsweredQuestion {
                    response,
                    permission_record: perm_for_audit,
                    outcome,
                })
            }
            Ok(Err(error)) => {
                tracing::info!(
                    target: "nexus::codex_questions",
                    session = %session,
                    request_id = %admitted.request_id,
                    %error,
                    "codex question offer ended without an operator answer; nothing written"
                );
                let (reason, answered_by) = match error {
                    HookPortError::DecisionTimeout { .. } => {
                        (DecisionCancelReason::Timeout, "system:timeout")
                    }
                    _ => (DecisionCancelReason::Refused, "system:port_error"),
                };
                Some(AnsweredQuestion {
                    response: None,
                    permission_record: perm_for_audit,
                    outcome: ElicitationDecisionOutcome::Cancelled {
                        reason,
                        answered_by: answered_by.to_string(),
                    },
                })
            }
            Err(_elapsed) => {
                tracing::warn!(
                    target: "nexus::codex_questions",
                    session = %session,
                    request_id = %admitted.request_id,
                    "codex question decision port did not return; nothing written"
                );
                Some(AnsweredQuestion {
                    response: None,
                    permission_record: perm_for_audit,
                    outcome: ElicitationDecisionOutcome::Cancelled {
                        reason: DecisionCancelReason::Timeout,
                        answered_by: "system:timeout".to_string(),
                    },
                })
            }
        }
    }

    /// Record the native settlement before asking the broker to retire the offer. The signal
    /// also vetoes further Lens admission for the offer.
    pub(crate) fn resolved_elsewhere(&self, rpc_id: &Value, params: &Value) {
        let admitted = self
            .admitted
            .lock()
            .unwrap()
            .get(&rpc_id.to_string())
            .cloned();
        let Some(admitted) = admitted else { return };
        // Publish the veto and its evidence together, before the broker can settle the offer.
        // Lens may concurrently reach a pre-write check and settle with the same evidence.
        let resolution = {
            let mut resolved = admitted.resolved.lock().unwrap();
            if resolved.is_some() {
                return;
            }
            let key_input_after_ask = match (admitted.input_at_ask, self.observe_input()) {
                (
                    OperatorInputObservation::Observed {
                        incarnation: asked,
                        last_key_input_at: prior_key,
                    },
                    OperatorInputObservation::Observed {
                        incarnation,
                        last_key_input_at,
                    },
                ) if asked == incarnation && last_key_input_at >= prior_key => {
                    Some(last_key_input_at.is_some_and(|at| at >= admitted.asked_at))
                }
                _ => None,
            };
            let elapsed_ms = tokio::time::Instant::now()
                .into_std()
                .saturating_duration_since(admitted.asked_at)
                .as_millis() as u64;
            // The standard notification carries only IDs, so answers are usually unreported (None).
            let empty_answers = params
                .get("answers")
                .and_then(Value::as_object)
                .map(Map::is_empty);
            let resolution = NativeElicitationResolution {
                // Codex reports no cause for a native resolution. Elapsed time, the absence of
                // observed keys and an absent or empty answers map only correlate with its TUI
                // timer; none identifies it. Every native resolution therefore settles neutral
                // (resolved in Codex); the evidence below is diagnostic only.
                gave_up: false,
                evidence: NativeResolutionEvidence {
                    tracker_continuous: key_input_after_ask.is_some(),
                    key_input_after_ask,
                    empty_answers,
                    elapsed_ms,
                },
            };
            *resolved = Some(resolution);
            resolution
        };
        let settled = self
            .config
            .broker
            .settle_native_elicitation(&admitted.request_id);
        admitted.native_wake.notify_one();
        tracing::info!(
            target: "nexus::codex_questions",
            request_id = %admitted.request_id,
            settled,
            gave_up = resolution.gave_up,
            "codex question resolved natively; remote offer settled"
        );
    }
}
