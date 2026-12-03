//! `ApprovalHandler` trait, the operator-brokered [`BrokeredApprovals`] used by headed Codex, and
//! the legacy [`AutoApprove`] fixture implementation.
//!
//! The trait supplies responses to server approval requests. Production headed Codex uses
//! [`BrokeredApprovals`]: command, file-change and permission approvals are put to the operator
//! through a [`HookDecisionPort`] (the daemon broker that relays ACP `session/request_permission`
//! to Lens) and fail closed when no port is attached or nobody answers.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use nexus_contracts::ids::SessionId;
use nexus_harness_core::{
    DecisionCancelReason, HarnessMode, HookDecisionPort, HookPortError, HookRecordPort,
    OneShotPermissionResponder, PermissionDecisionOutcome, PermissionOptionKindSpec,
    PermissionOptionSpec, PermissionRequestRecord,
};
use serde_json::{json, Value};
use tokio::sync::Notify;

use super::hooks::{
    append_hook_record_best_effort, codex_approval_observed_record, codex_approval_settled_record,
    now_ms, HOOK_RECORD_APPEND_TIMEOUT,
};
use super::protocol::method;

/// Result of [`ApprovalHandler::answer_with_audit`]: the JSON-RPC `result` to write to Codex
/// plus an optional transport-audit handle finalized at the actual socket writer.
pub struct ApprovalAnswer {
    pub response: Value,
    pub audit: Option<PendingApprovalWriteAudit>,
}

/// Carries a `WriteAuthorized` [`OneShotPermissionResponder`] from [`BrokeredApprovals`] to the
/// forwarder's actual JSON-RPC writer so the final `settled` [`nexus_harness_core::HarnessHookRecord`]
/// records `ResponseWrittenLocally`, `DeliveryUnknown`, or pre-write `RetiredUnattributed`.
pub struct PendingApprovalWriteAudit {
    hook_records: Option<Arc<dyn HookRecordPort>>,
    method_name: String,
    params: Value,
    record: PermissionRequestRecord,
    one_shot: OneShotPermissionResponder,
    outcome: PermissionDecisionOutcome,
    signal: Arc<OfferSignal>,
    _forget: Option<ForgetOnDrop>,
}

impl PendingApprovalWriteAudit {
    /// Returns `true` if Codex natively resolved this request before the response write ran.
    pub fn is_resolved(&self) -> bool {
        self.signal.is_resolved()
    }

    /// Confirm that the authorized JSON-RPC response was written and flushed locally, and persist
    /// the final `ResponseWrittenLocally` audit record.
    pub async fn confirm_local_write(self) {
        self.one_shot.confirm_local_write();
        emit_settled_approval(
            self.hook_records.as_ref(),
            &self.method_name,
            &self.params,
            &self.record,
            &self.one_shot,
            &self.outcome,
        )
        .await;
    }

    /// Mark an attempted response write whose transport/flush outcome failed as `DeliveryUnknown`
    /// and persist the final audit record.
    pub async fn mark_delivery_unknown(self, reason: &str) {
        let state = self.one_shot.mark_delivery_unknown();
        tracing::warn!(
            target: "nexus::codex_approvals",
            session = %self.record.session_id,
            request_id = %self.record.request_id,
            method = %self.method_name,
            ?state,
            reason,
            "codex approval response write outcome unknown"
        );
        emit_settled_approval(
            self.hook_records.as_ref(),
            &self.method_name,
            &self.params,
            &self.record,
            &self.one_shot,
            &self.outcome,
        )
        .await;
    }

    /// Retire a write-authorized approval that was refused before any bytes were written (e.g.
    /// native `serverRequest/resolved` or runtime revocation arrived before socket submission).
    pub async fn retire_before_write(
        self,
        cancel_reason: DecisionCancelReason,
        answered_by: &str,
    ) {
        let _ = self.one_shot.retire_pre_write_refusal();
        let cancelled = PermissionDecisionOutcome::Cancelled {
            reason: cancel_reason,
            answered_by: answered_by.to_string(),
        };
        emit_settled_approval(
            self.hook_records.as_ref(),
            &self.method_name,
            &self.params,
            &self.record,
            &self.one_shot,
            &cancelled,
        )
        .await;
    }

    /// Emit the `WriteAuthorized` audit record when a direct caller invokes [`ApprovalHandler::answer`]
    /// without a socket writer.
    pub async fn emit_write_authorized(self) {
        emit_settled_approval(
            self.hook_records.as_ref(),
            &self.method_name,
            &self.params,
            &self.record,
            &self.one_shot,
            &self.outcome,
        )
        .await;
    }
}

/// Decides the JSON-RPC `result` to respond with when codex sends a
/// server→client approval request.
#[async_trait::async_trait]
pub trait ApprovalHandler: Send + Sync {
    /// Called for each server→client request whose `method` is one of the
    /// approval methods. Return the JSON value to place in `result`.
    async fn ask(&self, session: &SessionId, method: &str, params: &Value) -> Value;

    /// Answer one native server request identified by its JSON-RPC id. `None` means write no
    /// response: the native request was already resolved elsewhere. The default delegates to
    /// [`ask`](Self::ask).
    async fn answer(
        &self,
        session: &SessionId,
        _rpc_id: &Value,
        method: &str,
        params: &Value,
    ) -> Option<Value> {
        Some(self.ask(session, method, params).await)
    }

    /// Answer one native server request and return any [`PendingApprovalWriteAudit`] handle so the
    /// forwarder's socket writer can confirm `ResponseWrittenLocally`, `DeliveryUnknown`, or
    /// pre-write refusal. The default delegates to [`answer`](Self::answer) with no audit handle.
    async fn answer_with_audit(
        &self,
        session: &SessionId,
        rpc_id: &Value,
        method: &str,
        params: &Value,
    ) -> Option<ApprovalAnswer> {
        self.answer(session, rpc_id, method, params)
            .await
            .map(|response| ApprovalAnswer {
                response,
                audit: None,
            })
    }

    /// Codex reported `serverRequest/resolved` for `rpc_id`: the request was answered or closed
    /// elsewhere (e.g. the attached TUI). The default does nothing.
    fn resolved_elsewhere(&self, _session: &SessionId, _rpc_id: &Value) {}

    /// The forwarder admits a native server request synchronously, in notification order, before
    /// spawning its [`answer`](Self::answer). Any `serverRequest/resolved` read after this call
    /// finds the admission, however late the answer task first runs. The default does nothing.
    fn admit(&self, _session: &SessionId, _rpc_id: &Value, _method: &str) {}
}

/// Is `method` one of the operator approvals T-473 brokers (command, file change, permissions)?
pub(crate) fn is_operator_approval(m: &str) -> bool {
    matches!(
        m,
        method::CMD_REQUEST_APPROVAL
            | method::FILE_REQUEST_APPROVAL
            | method::PERMISSIONS_REQUEST_APPROVAL
    )
}

/// Native decisions Codex offered for this request (`availableDecisions`; object variants are
/// named by their single key), or `None` when the request lists none, in which case the plain
/// schema decisions apply.
fn offered_decisions(params: &Value) -> Option<Vec<String>> {
    let list = params.get("availableDecisions")?.as_array()?;
    Some(
        list.iter()
            .filter_map(|d| match d {
                Value::String(s) => Some(s.clone()),
                Value::Object(o) if o.len() == 1 => o.keys().next().cloned(),
                _ => None,
            })
            .collect(),
    )
}

/// Did Codex offer native decision `d` (always true when it listed none)?
fn offers(params: &Value, d: &str) -> bool {
    offered_decisions(params).map_or(true, |list| list.iter().any(|o| o == d))
}

/// The native negative decision Codex offered: `decline` (continue the turn) when offered, else
/// `cancel` (interrupt the turn). `None` when Codex offered neither; then no negative is sent.
fn negative_decision(params: &Value) -> Option<&'static str> {
    if offers(params, "decline") {
        Some("decline")
    } else if offers(params, "cancel") {
        Some("cancel")
    } else {
        None
    }
}

/// Is `method` brokered here (command, file change, permissions)?
fn brokered(m: &str) -> bool {
    matches!(
        m,
        method::CMD_REQUEST_APPROVAL
            | method::FILE_REQUEST_APPROVAL
            | method::PERMISSIONS_REQUEST_APPROVAL
    )
}

/// Fail-closed native response for an operator approval nobody may or can answer: the native
/// negative Codex offered for a command or file change, and no additional permissions. `None`
/// when no response may be written (another method, or Codex offered no negative decision; the
/// native request then stays with the local TUI).
pub(crate) fn declined_response(m: &str, params: &Value) -> Option<Value> {
    match m {
        method::CMD_REQUEST_APPROVAL | method::FILE_REQUEST_APPROVAL => {
            negative_decision(params).map(|d| json!({ "decision": d }))
        }
        method::PERMISSIONS_REQUEST_APPROVAL => Some(json!({ "permissions": {} })),
        _ => None,
    }
}

const OPT_ALLOW_ONCE: &str = "allow_once";
const OPT_ALLOW_ALWAYS: &str = "allow_always";
const OPT_REJECT_ONCE: &str = "reject_once";
/// Grace beyond the broker deadline before the adapter stops waiting on its own.
const PORT_GRACE: Duration = Duration::from_secs(5);

/// Native ids of the offers currently waiting on the operator, keyed by JSON-RPC id.
#[derive(Default)]
struct OfferBook {
    /// Admitted native requests by JSON-RPC id, from admission until their answer returns.
    open: HashMap<String, OpenOffer>,
}

struct OpenOffer {
    request_id: String,
    signal: Arc<OfferSignal>,
}

/// Shared between one waiting answer and `resolved_elsewhere`: set once when Codex reports the
/// native request resolved, and wakes the waiter so it stops waiting on the operator.
#[derive(Default)]
struct OfferSignal {
    /// Shared with the decision port, which refuses to open the offer once it is set.
    resolved: Arc<AtomicBool>,
    wake: Notify,
}

impl OfferSignal {
    fn mark_resolved(&self) -> bool {
        let first = !self.resolved.swap(true, Ordering::SeqCst);
        self.wake.notify_one();
        first
    }

    fn is_resolved(&self) -> bool {
        self.resolved.load(Ordering::SeqCst)
    }
}

/// Retires the remote offer when the wait for it is dropped without an operator answer (runtime
/// retired, forwarder aborted) via `retire_offer`. A native resolution is reported to the broker
/// by `resolved_elsewhere` instead. Disarmed once the port returned a decision.
struct OfferGuard {
    port: Arc<dyn HookDecisionPort>,
    request_id: String,
    signal: Arc<OfferSignal>,
    armed: bool,
}

impl OfferGuard {
    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for OfferGuard {
    fn drop(&mut self) {
        // A native resolution already reached the broker from `resolved_elsewhere`.
        if !self.armed || self.signal.is_resolved() {
            return;
        }
        let settled = self.port.retire_offer(&self.request_id);
        tracing::info!(
            target: "nexus::codex_approvals",
            request_id = %self.request_id,
            settled,
            "codex approval wait dropped; remote offer retired without an answer"
        );
    }
}

/// Puts headed Codex approvals to the operator through a [`HookDecisionPort`].
///
/// - `item/commandExecution/requestApproval` and `item/fileChange/requestApproval` map
///   `allow_once` → `accept`, `allow_always` → `acceptForSession`, anything else → `decline`.
/// - `item/permissions/requestApproval` grants exactly the requested profile (`scope: "turn"` or
///   `"session"`) on allow, and grants nothing (`{ permissions: {} }`) otherwise.
/// - No port, a cancelled decision, a port error or a timeout all decline. Nothing is ever
///   accepted without an operator choice.
/// - When Codex reports `serverRequest/resolved` first, the offer is dismissed and no response
///   is written.
///
/// `item/tool/requestUserInput` is not brokered here (owned by the Codex question slice) and
/// keeps the legacy response.
pub struct BrokeredApprovals {
    port: Option<Arc<dyn HookDecisionPort>>,
    hook_records: Option<Arc<dyn HookRecordPort>>,
    deadline_ms: Option<u64>,
    book: Arc<Mutex<OfferBook>>,
}

static OFFER_SEQ: AtomicU64 = AtomicU64::new(0);

impl BrokeredApprovals {
    /// `port` is the operator decision port; `None` fails every approval closed.
    ///
    /// Approvals default to untimed (`deadline_ms: None`), waiting until answered, cancelled,
    /// retired, or resolved natively in the TUI.
    pub fn new(port: Option<Arc<dyn HookDecisionPort>>) -> Self {
        BrokeredApprovals {
            port,
            hook_records: None,
            deadline_ms: None,
            book: Arc::new(Mutex::new(OfferBook::default())),
        }
    }

    /// Attach a record-first [`HookRecordPort`] (`T-209`) for body-free observed and settled
    /// approval audit records.
    pub fn with_hook_records(mut self, hook_records: Option<Arc<dyn HookRecordPort>>) -> Self {
        self.hook_records = hook_records;
        self
    }

    /// Override the operator deadline advertised on each offer.
    pub fn with_deadline_ms(mut self, deadline_ms: u64) -> Self {
        self.deadline_ms = Some(deadline_ms.max(1));
        self
    }

    /// Explicitly set or clear the operator deadline advertised on each offer.
    pub fn with_optional_deadline_ms(mut self, deadline_ms: Option<u64>) -> Self {
        self.deadline_ms = deadline_ms.map(|ms| ms.max(1));
        self
    }

    /// Admit `rpc_key` (idempotent): its request id and the shared resolved flag the broker checks
    /// at open admission. Returns the admission.
    fn register(&self, session: &SessionId, rpc_key: &str) -> (String, Arc<OfferSignal>) {
        let mut book = self.book.lock().unwrap();
        let offer = book.open.entry(rpc_key.to_string()).or_insert_with(|| {
            let seq = OFFER_SEQ.fetch_add(1, Ordering::Relaxed) + 1;
            OpenOffer {
                request_id: format!("codex:{}:{}:{seq}", session.0, rpc_key.trim_matches('"')),
                signal: Arc::new(OfferSignal::default()),
            }
        });
        (offer.request_id.clone(), offer.signal.clone())
    }
}

/// Drops an admission on every exit path of its answer (including after transport write finish).
struct ForgetOnDrop {
    book: Arc<Mutex<OfferBook>>,
    key: String,
}

impl Drop for ForgetOnDrop {
    fn drop(&mut self) {
        self.book.lock().unwrap().open.remove(&self.key);
    }
}

fn rpc_key(rpc_id: &Value) -> String {
    rpc_id.to_string()
}

fn non_empty_str<'a>(params: &'a Value, key: &str) -> Option<&'a str> {
    params
        .get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

fn command_text(params: &Value) -> Option<String> {
    match params.get("command") {
        Some(Value::String(s)) if !s.trim().is_empty() => Some(s.trim().to_string()),
        Some(Value::Array(parts)) => {
            let joined = parts
                .iter()
                .filter_map(Value::as_str)
                .collect::<Vec<_>>()
                .join(" ");
            (!joined.trim().is_empty()).then_some(joined)
        }
        _ => None,
    }
}

fn with_reason(title: String, params: &Value) -> String {
    match non_empty_str(params, "reason") {
        Some(reason) => format!("{title} — {reason}"),
        None => title,
    }
}

fn offer_title(m: &str, params: &Value) -> String {
    match m {
        method::CMD_REQUEST_APPROVAL => {
            let base = match command_text(params) {
                Some(cmd) => format!("Run command: {cmd}"),
                None => "Run command".to_string(),
            };
            let base = match non_empty_str(params, "cwd") {
                Some(cwd) => format!("{base} (in {cwd})"),
                None => base,
            };
            with_reason(base, params)
        }
        method::FILE_REQUEST_APPROVAL => {
            let base = match non_empty_str(params, "grantRoot") {
                Some(root) => format!("Apply file changes under {root}"),
                None => "Apply file changes".to_string(),
            };
            with_reason(base, params)
        }
        _ => {
            let base = match permission_details(params) {
                Some(details) => format!("Grant additional permissions: {details}"),
                None => format!(
                    "Grant additional permissions (request larger than {MAX_PERMISSION_DETAIL} \
                     characters cannot be shown in full; deny only)"
                ),
            };
            with_reason(base, params)
        }
    }
}

/// Largest native request disclosed verbatim as ACP `toolCall.rawInput`.
const MAX_RAW_INPUT_BYTES: usize = 64 * 1024;

/// The native request params exactly as Codex sent them (command, cwd, reason, requested
/// permission profile, proposed amendments, ...), so the operator can inspect what an allow
/// grants. Oversized requests disclose their size only; a permission request that large is
/// already deny-only.
fn raw_input_for(params: &Value) -> Value {
    match serde_json::to_vec(params) {
        Ok(bytes) if bytes.len() <= MAX_RAW_INPUT_BYTES => params.clone(),
        Ok(bytes) => json!({ "truncated": true, "bytes": bytes.len() }),
        Err(_) => json!({ "truncated": true }),
    }
}

/// Longest requested permission profile shown to the operator. A larger request offers only
/// Deny: nothing is granted that the operator could not read.
const MAX_PERMISSION_DETAIL: usize = 1500;

/// The requested permission profile exactly as it will be granted on allow (compact JSON), or
/// `None` when it is too large to show in full.
fn permission_details(params: &Value) -> Option<String> {
    let requested = params
        .get("permissions")
        .filter(|p| p.is_object())
        .cloned()
        .unwrap_or_else(|| json!({}));
    let text = serde_json::to_string(&requested).ok()?;
    (text.chars().count() <= MAX_PERMISSION_DETAIL).then_some(text)
}

fn offer_options(m: &str, params: &Value) -> Vec<PermissionOptionSpec> {
    if m == method::PERMISSIONS_REQUEST_APPROVAL && permission_details(params).is_none() {
        return vec![PermissionOptionSpec {
            option_id: OPT_REJECT_ONCE.into(),
            name: "Deny".into(),
            kind: PermissionOptionKindSpec::RejectOnce,
        }];
    }
    if m == method::PERMISSIONS_REQUEST_APPROVAL {
        return vec![
            option(
                OPT_ALLOW_ONCE,
                "Allow for this turn",
                PermissionOptionKindSpec::AllowOnce,
            ),
            option(
                OPT_ALLOW_ALWAYS,
                "Allow for this session",
                PermissionOptionKindSpec::AllowAlways,
            ),
            option(
                OPT_REJECT_ONCE,
                "Deny",
                PermissionOptionKindSpec::RejectOnce,
            ),
        ];
    }
    // Command and file-change approvals: offer only what Codex offered natively.
    let mut options = Vec::new();
    if offers(params, "accept") {
        options.push(option(
            OPT_ALLOW_ONCE,
            "Allow once",
            PermissionOptionKindSpec::AllowOnce,
        ));
    }
    if offers(params, "acceptForSession") {
        options.push(option(
            OPT_ALLOW_ALWAYS,
            "Allow for this session",
            PermissionOptionKindSpec::AllowAlways,
        ));
    }
    match negative_decision(params) {
        Some("decline") => options.push(option(
            OPT_REJECT_ONCE,
            "Deny",
            PermissionOptionKindSpec::RejectOnce,
        )),
        Some(_) => options.push(option(
            OPT_REJECT_ONCE,
            "Deny and stop the turn",
            PermissionOptionKindSpec::RejectOnce,
        )),
        None => {}
    }
    options
}

fn option(id: &str, name: &str, kind: PermissionOptionKindSpec) -> PermissionOptionSpec {
    PermissionOptionSpec {
        option_id: id.into(),
        name: name.into(),
        kind,
    }
}

/// Native response for an operator's selected option. Unknown options decline.
fn selected_response(m: &str, params: &Value, option_id: &str) -> Option<Value> {
    if m == method::PERMISSIONS_REQUEST_APPROVAL && permission_details(params).is_none() {
        // Never grant a profile the operator could not read in full.
        return declined_response(m, params);
    }
    match (m, option_id) {
        (method::PERMISSIONS_REQUEST_APPROVAL, OPT_ALLOW_ONCE | OPT_ALLOW_ALWAYS) => {
            let scope = if option_id == OPT_ALLOW_ALWAYS {
                "session"
            } else {
                "turn"
            };
            let granted = params
                .get("permissions")
                .filter(|p| p.is_object())
                .cloned()
                .unwrap_or_else(|| json!({}));
            Some(json!({ "permissions": granted, "scope": scope }))
        }
        (method::CMD_REQUEST_APPROVAL | method::FILE_REQUEST_APPROVAL, OPT_ALLOW_ONCE)
            if offers(params, "accept") =>
        {
            Some(json!({ "decision": "accept" }))
        }
        (method::CMD_REQUEST_APPROVAL | method::FILE_REQUEST_APPROVAL, OPT_ALLOW_ALWAYS)
            if offers(params, "acceptForSession") =>
        {
            Some(json!({ "decision": "acceptForSession" }))
        }
        _ => declined_response(m, params),
    }
}

async fn emit_settled_approval(
    hook_records: Option<&Arc<dyn HookRecordPort>>,
    method_name: &str,
    params: &Value,
    record: &PermissionRequestRecord,
    one_shot: &OneShotPermissionResponder,
    outcome: &PermissionDecisionOutcome,
) {
    if let Some(rec_port) = hook_records {
        let audit = one_shot.audit_record(outcome, now_ms());
        let settled = codex_approval_settled_record(method_name, params, record, &audit);
        append_hook_record_best_effort(rec_port, settled, "codex approval settled").await;
    }
}

#[allow(clippy::too_many_arguments)]
async fn authorize_or_retire_declined(
    hook_records: Option<&Arc<dyn HookRecordPort>>,
    method_name: &str,
    params: &Value,
    record: PermissionRequestRecord,
    one_shot: OneShotPermissionResponder,
    outcome: PermissionDecisionOutcome,
    declined: Option<Value>,
    signal: Arc<OfferSignal>,
    forget: Option<ForgetOnDrop>,
) -> Option<ApprovalAnswer> {
    if let Some(response) = declined {
        let _ = one_shot.authorize_single_write(&outcome);
        Some(ApprovalAnswer {
            response,
            audit: Some(PendingApprovalWriteAudit {
                hook_records: hook_records.cloned(),
                method_name: method_name.to_string(),
                params: params.clone(),
                record,
                one_shot,
                outcome,
                signal,
                _forget: forget,
            }),
        })
    } else {
        one_shot.retire_before_write();
        emit_settled_approval(
            hook_records,
            method_name,
            params,
            &record,
            &one_shot,
            &outcome,
        )
        .await;
        None
    }
}

#[async_trait::async_trait]
impl ApprovalHandler for BrokeredApprovals {
    async fn ask(&self, session: &SessionId, m: &str, params: &Value) -> Value {
        // Without a native request id there is no way to correlate a dismissal; still broker.
        self.answer(session, &Value::Null, m, params)
            .await
            .unwrap_or_else(|| declined_response(m, params).unwrap_or_else(|| json!({})))
    }

    async fn answer(
        &self,
        session: &SessionId,
        rpc_id: &Value,
        m: &str,
        params: &Value,
    ) -> Option<Value> {
        let answer = self.answer_with_audit(session, rpc_id, m, params).await?;
        if let Some(audit) = answer.audit {
            audit.emit_write_authorized().await;
        }
        Some(answer.response)
    }

    async fn answer_with_audit(
        &self,
        session: &SessionId,
        rpc_id: &Value,
        m: &str,
        params: &Value,
    ) -> Option<ApprovalAnswer> {
        if !brokered(m) {
            // Not an operator approval brokered by T-473: keep the legacy response.
            return Some(ApprovalAnswer {
                response: AutoApprove.ask(session, m, params).await,
                audit: None,
            });
        }
        let declined = declined_response(m, params);
        let key = rpc_key(rpc_id);
        // An id-less call (`ask`) cannot be correlated with `serverRequest/resolved`.
        let tracked = !rpc_id.is_null();
        let (request_id, signal) = if tracked {
            // Normally admitted by the forwarder already; direct callers are admitted here.
            let (request_id, signal) = self.register(session, &key);
            (request_id, Some(signal))
        } else {
            let seq = OFFER_SEQ.fetch_add(1, Ordering::Relaxed) + 1;
            (format!("codex:{}:untracked:{seq}", session.0), None)
        };
        let forget = tracked.then(|| ForgetOnDrop {
            book: self.book.clone(),
            key: key.clone(),
        });
        if signal.as_ref().is_some_and(|s| s.is_resolved()) {
            // Resolved natively before this answer ran: nothing opens, nothing is written.
            return None;
        }

        let item = non_empty_str(params, "itemId").unwrap_or("item");
        let tool_call_id = match non_empty_str(params, "approvalId") {
            Some(approval) => format!("{item}:{approval}"),
            None => item.to_string(),
        };
        let options = offer_options(m, params);
        let record = PermissionRequestRecord {
            request_id: request_id.clone(),
            session_id: session.0.clone(),
            runtime_id: session.0.clone(),
            harness: "codex".into(),
            mode: HarnessMode::AppServer,
            tool_call_id,
            tool_title: Some(offer_title(m, params)),
            options,
            deadline_ms: self.deadline_ms,
            raw_input: Some(raw_input_for(params)),
        };
        let one_shot = OneShotPermissionResponder::new(record.clone());
        let signal = signal.unwrap_or_default();

        // Record-first (T-209): persist a strictly body-free observed record BEFORE offering to
        // the decision broker. Record failure fails closed without opening an offer.
        if let Some(rec_port) = self.hook_records.as_ref() {
            let observed = codex_approval_observed_record(m, params, &record, now_ms());
            let observed_res = tokio::select! {
                biased;
                _ = signal.wake.notified(), if tracked => None,
                res = tokio::time::timeout(
                    HOOK_RECORD_APPEND_TIMEOUT,
                    rec_port.append_record(observed),
                ) => Some(res),
            };
            if signal.is_resolved() || observed_res.is_none() {
                one_shot.retire_before_write();
                let dismissed = PermissionDecisionOutcome::Cancelled {
                    reason: DecisionCancelReason::Dismissed,
                    answered_by: "native:tui".to_string(),
                };
                emit_settled_approval(
                    self.hook_records.as_ref(),
                    m,
                    params,
                    &record,
                    &one_shot,
                    &dismissed,
                )
                .await;
                return None;
            }
            match observed_res.unwrap() {
                Ok(Ok(_)) => {}
                Ok(Err(error)) => {
                    tracing::warn!(
                        target: "nexus::codex_approvals",
                        session = %session,
                        request_id = %request_id,
                        method = m,
                        %error,
                        "codex approval record-first append failed; declining fail-closed"
                    );
                    let failed = PermissionDecisionOutcome::Cancelled {
                        reason: DecisionCancelReason::RecordWriteFailed,
                        answered_by: "system:record_write_failed".to_string(),
                    };
                    return authorize_or_retire_declined(
                        self.hook_records.as_ref(),
                        m,
                        params,
                        record,
                        one_shot,
                        failed,
                        declined,
                        signal,
                        forget,
                    )
                    .await;
                }
                Err(_) => {
                    tracing::warn!(
                        target: "nexus::codex_approvals",
                        session = %session,
                        request_id = %request_id,
                        method = m,
                        "codex approval record-first append timed out; declining fail-closed"
                    );
                    let failed = PermissionDecisionOutcome::Cancelled {
                        reason: DecisionCancelReason::RecordWriteFailed,
                        answered_by: "system:record_write_failed".to_string(),
                    };
                    return authorize_or_retire_declined(
                        self.hook_records.as_ref(),
                        m,
                        params,
                        record,
                        one_shot,
                        failed,
                        declined,
                        signal,
                        forget,
                    )
                    .await;
                }
            }
        }

        let Some(port) = self.port.as_ref() else {
            tracing::warn!(
                target: "nexus::codex_approvals",
                session = %session,
                method = m,
                reason = "no_decision_port",
                "codex approval declined: no operator decision port attached"
            );
            let cancelled = PermissionDecisionOutcome::Cancelled {
                reason: DecisionCancelReason::Unsupported,
                answered_by: "system:no_decision_port".to_string(),
            };
            return authorize_or_retire_declined(
                self.hook_records.as_ref(),
                m,
                params,
                record,
                one_shot,
                cancelled,
                declined,
                signal,
                forget,
            )
            .await;
        };
        if record.options.is_empty() {
            // Codex offered nothing the operator can choose here.
            let cancelled = PermissionDecisionOutcome::Cancelled {
                reason: DecisionCancelReason::Unsupported,
                answered_by: "system:no_offered_options".to_string(),
            };
            return authorize_or_retire_declined(
                self.hook_records.as_ref(),
                m,
                params,
                record,
                one_shot,
                cancelled,
                declined,
                signal,
                forget,
            )
            .await;
        }

        let _ = one_shot.claim();
        let mut guard = OfferGuard {
            port: port.clone(),
            request_id: request_id.clone(),
            signal: signal.clone(),
            armed: true,
        };
        // The port refuses the open once Codex resolved the request natively (checked atomically
        // with its admission), so a natively resolved request never becomes actionable.
        let decision =
            port.request_permission_unless_resolved(record.clone(), signal.resolved.clone());
        let outcome = tokio::select! {
            // Poll the port first so the offer is inserted before a resolution can retire it.
            biased;
            outcome = async {
                match self.deadline_ms {
                    Some(ms) => {
                        let wait = Duration::from_millis(ms).saturating_add(PORT_GRACE);
                        tokio::time::timeout(wait, decision).await.map_err(|_| ())
                    }
                    None => Ok(decision.await),
                }
            } => Some(outcome),
            _ = signal.wake.notified(), if tracked => None,
        };
        if outcome.is_some() {
            guard.disarm();
        }
        drop(guard);
        if signal.is_resolved() {
            one_shot.retire_before_write();
            let dismissed = PermissionDecisionOutcome::Cancelled {
                reason: DecisionCancelReason::Dismissed,
                answered_by: "native:tui".to_string(),
            };
            emit_settled_approval(
                self.hook_records.as_ref(),
                m,
                params,
                &record,
                &one_shot,
                &dismissed,
            )
            .await;
            tracing::info!(
                target: "nexus::codex_approvals",
                session = %session,
                request_id = %request_id,
                "codex approval natively resolved before this adapter's native write; no response written (any remote choice was at most committed at the broker, never written to Codex)"
            );
            return None;
        }
        let outcome = outcome?;
        let answer = match outcome {
            Ok(Ok(PermissionDecisionOutcome::Selected {
                option_id,
                answered_by,
            })) => {
                let selected = PermissionDecisionOutcome::Selected {
                    option_id: option_id.clone(),
                    answered_by: answered_by.clone(),
                };
                match one_shot.authorize_single_write(&selected) {
                    Ok(()) => {
                        tracing::info!(
                            target: "nexus::codex_approvals",
                            session = %session,
                            request_id = %request_id,
                            option_id = %option_id,
                            answered_by = %answered_by,
                            "codex approval answered"
                        );
                        match selected_response(m, params, &option_id) {
                            Some(response) => Some(ApprovalAnswer {
                                response,
                                audit: Some(PendingApprovalWriteAudit {
                                    hook_records: self.hook_records.clone(),
                                    method_name: m.to_string(),
                                    params: params.clone(),
                                    record,
                                    one_shot,
                                    outcome: selected,
                                    signal,
                                    _forget: forget,
                                }),
                            }),
                            None => {
                                one_shot.retire_pre_write_refusal();
                                emit_settled_approval(
                                    self.hook_records.as_ref(),
                                    m,
                                    params,
                                    &record,
                                    &one_shot,
                                    &selected,
                                )
                                .await;
                                None
                            }
                        }
                    }
                    Err(HookPortError::InvalidOption { .. }) => {
                        tracing::warn!(
                            target: "nexus::codex_approvals",
                            session = %session,
                            request_id = %request_id,
                            option_id = %option_id,
                            "codex approval selected unoffered option; declining fail-closed"
                        );
                        let invalid = PermissionDecisionOutcome::Cancelled {
                            reason: DecisionCancelReason::InvalidOption,
                            answered_by,
                        };
                        authorize_or_retire_declined(
                            self.hook_records.as_ref(),
                            m,
                            params,
                            record,
                            one_shot,
                            invalid,
                            declined,
                            signal,
                            forget,
                        )
                        .await
                    }
                    Err(_) => {
                        one_shot.retire_before_write();
                        None
                    }
                }
            }
            Ok(Ok(PermissionDecisionOutcome::Cancelled {
                reason,
                answered_by,
            })) => {
                tracing::info!(
                    target: "nexus::codex_approvals",
                    session = %session,
                    request_id = %request_id,
                    ?reason,
                    answered_by = %answered_by,
                    "codex approval cancelled; declining"
                );
                let cancelled = PermissionDecisionOutcome::Cancelled {
                    reason,
                    answered_by,
                };
                authorize_or_retire_declined(
                    self.hook_records.as_ref(),
                    m,
                    params,
                    record,
                    one_shot,
                    cancelled,
                    declined,
                    signal,
                    forget,
                )
                .await
            }
            Ok(Err(error)) => {
                tracing::warn!(
                    target: "nexus::codex_approvals",
                    session = %session,
                    request_id = %request_id,
                    %error,
                    "codex approval decision failed; declining"
                );
                let (reason, answered_by) = match error {
                    HookPortError::DecisionTimeout { .. } => {
                        (DecisionCancelReason::Timeout, "system:timeout")
                    }
                    _ => (DecisionCancelReason::Refused, "system:port_error"),
                };
                let failed = PermissionDecisionOutcome::Cancelled {
                    reason,
                    answered_by: answered_by.to_string(),
                };
                authorize_or_retire_declined(
                    self.hook_records.as_ref(),
                    m,
                    params,
                    record,
                    one_shot,
                    failed,
                    declined,
                    signal,
                    forget,
                )
                .await
            }
            Err(_) => {
                tracing::warn!(
                    target: "nexus::codex_approvals",
                    session = %session,
                    request_id = %request_id,
                    "codex approval decision port did not return; declining"
                );
                let timed_out = PermissionDecisionOutcome::Cancelled {
                    reason: DecisionCancelReason::Timeout,
                    answered_by: "system:timeout".to_string(),
                };
                authorize_or_retire_declined(
                    self.hook_records.as_ref(),
                    m,
                    params,
                    record,
                    one_shot,
                    timed_out,
                    declined,
                    signal,
                    forget,
                )
                .await
            }
        };
        if answer.is_none() {
            tracing::warn!(
                target: "nexus::codex_approvals",
                session = %session,
                request_id = %request_id,
                "codex offered no native negative decision; request left to the local TUI"
            );
        }
        answer
    }

    fn admit(&self, session: &SessionId, rpc_id: &Value, method: &str) {
        if brokered(method) && !rpc_id.is_null() {
            self.register(session, &rpc_key(rpc_id));
        }
    }

    fn resolved_elsewhere(&self, session: &SessionId, rpc_id: &Value) {
        let key = rpc_key(rpc_id);
        let signal = {
            let book = self.book.lock().unwrap();
            // Not admitted: not a brokered approval, or its answer already returned. Nothing can
            // open for it any more, so nothing needs remembering.
            book.open
                .get(&key)
                .map(|offer| (offer.request_id.clone(), offer.signal.clone()))
        };
        // `mark_resolved` sets the flag the port checks at open admission *before* the broker is
        // asked to dismiss: an offer not yet admitted is refused, an admitted one is dismissed.
        // No bounded bookkeeping in the broker, so nothing can be evicted. Then the waiting
        // answer is woken.
        if let Some((request_id, signal)) = signal {
            if signal.mark_resolved() {
                let settled = self
                    .port
                    .as_ref()
                    .is_some_and(|port| port.dismiss_answered_elsewhere(&request_id));
                tracing::info!(
                    target: "nexus::codex_approvals",
                    session = %session,
                    request_id = %request_id,
                    settled,
                    "codex approval resolved natively; remote offer dismissed or refused"
                );
            }
        }
    }
}

/// Always approves — returns the schema-correct response shape for each
/// approval method type.
///
/// # Pinned response shapes (schema source of truth)
///
/// - `item/commandExecution/requestApproval`
///   → `CommandExecutionRequestApprovalResponse { decision: CommandExecutionApprovalDecision }`
///   Schema: `codex-rs/app-server-protocol/schema/json/CommandExecutionRequestApprovalResponse.json`
///   `required: ["decision"]`; AutoApprove → `{"decision": "accept"}`
///
/// - `item/fileChange/requestApproval`
///   → `FileChangeRequestApprovalResponse { decision: FileChangeApprovalDecision }`
///   Schema: `…/FileChangeRequestApprovalResponse.json`
///   `required: ["decision"]`; AutoApprove → `{"decision": "accept"}`
///
/// - `item/permissions/requestApproval`
///   → `PermissionsRequestApprovalResponse { permissions: GrantedPermissionProfile, scope?, strictAutoReview? }`
///   Schema: `…/PermissionsRequestApprovalResponse.json`
///   `required: ["permissions"]`; AutoApprove → `{"permissions": {}}` (empty grant profile —
///   both `fileSystem` and `network` are nullable, so `{}` is a valid minimal grant)
///
/// - `item/tool/requestUserInput`
///   → `ToolRequestUserInputResponse { answers: { <id>: ToolRequestUserInputAnswer } }`
///   Schema: `…/ToolRequestUserInputResponse.json`
///   `required: ["answers"]`; AutoApprove → `{"answers": {}}` (empty map — no input to give;
///   safe because `answers` is `additionalProperties: ToolRequestUserInputAnswer`, so an empty
///   object is schema-valid)
///
/// Legacy fixture handler. Production headed Codex uses [`BrokeredApprovals`]; this one does not
/// ask an operator.
pub struct AutoApprove;

#[async_trait::async_trait]
impl ApprovalHandler for AutoApprove {
    async fn ask(&self, _session: &SessionId, method: &str, _params: &Value) -> Value {
        match method {
            // item/commandExecution/requestApproval
            // Schema: CommandExecutionRequestApprovalResponse.json — required: ["decision"]
            // CommandExecutionApprovalDecision enum: "accept" | "acceptForSession" | object variants | "decline" | "cancel"
            method::CMD_REQUEST_APPROVAL => {
                serde_json::json!({ "decision": "accept" })
            }
            // item/fileChange/requestApproval
            // Schema: FileChangeRequestApprovalResponse.json — required: ["decision"]
            // FileChangeApprovalDecision enum: "accept" | "acceptForSession" | "decline" | "cancel"
            method::FILE_REQUEST_APPROVAL => {
                serde_json::json!({ "decision": "accept" })
            }
            // item/permissions/requestApproval
            // Schema: PermissionsRequestApprovalResponse.json — required: ["permissions"]
            // GrantedPermissionProfile: { fileSystem?: AdditionalFileSystemPermissions|null, network?: AdditionalNetworkPermissions|null }
            // Both fields are nullable so {} is a valid minimal grant profile.
            method::PERMISSIONS_REQUEST_APPROVAL => {
                serde_json::json!({ "permissions": {} })
            }
            // item/tool/requestUserInput
            // Schema: ToolRequestUserInputResponse.json — required: ["answers"]
            // answers: { [id: string]: ToolRequestUserInputAnswer } — empty map is valid.
            method::TOOL_REQUEST_USER_INPUT => {
                serde_json::json!({ "answers": {} })
            }
            // Unknown approval method — return empty result to avoid hanging codex.
            _ => serde_json::json!({}),
        }
    }
}
