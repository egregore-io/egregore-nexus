//! `spawn_codex_forwarder` — bridges a [`CodexAppServerClient`] notification
//! stream into the nexus [`EventSink`] as [`WsEvent::AgentUpdate`] events.
//!
//! # Coalescing
//! Consecutive `Text` deltas are coalesced into a single emit within a ~50 ms
//! window. When the FIRST Text delta is buffered, a fixed `flush_at` deadline
//! is set (`now + 50 ms`). Subsequent Text deltas extend the buffer but do NOT
//! re-arm the deadline. When `flush_at` is reached, the buffer is flushed
//! regardless of how many deltas are still arriving. This guarantees bounded
//! latency (~50 ms after the first delta) even under a steady stream where
//! inter-delta gaps are less than 50 ms. A non-Text event flushes buffered
//! text before emitting itself. `TurnEnd` does the same. No text is ever
//! dropped.
//!
//! Codex also sends `item/completed` snapshots for `agentMessage` items after
//! already streaming `item/agentMessage/delta`. The forwarder tracks streamed
//! item ids and suppresses those final snapshots so the durable Nexus stream
//! contains one assistant transcript, not streamed text plus a duplicate final.
//!
//! # Approval handling
//! When codex sends a server→client request (`id: Some(_)`) whose method is
//! one of {CMD_REQUEST_APPROVAL, FILE_REQUEST_APPROVAL,
//! PERMISSIONS_REQUEST_APPROVAL, TOOL_REQUEST_USER_INPUT}, the forwarder calls
//! `approvals.ask(session, method, params)` and immediately responds via
//! `client.respond(id, result)`. The notification path is unchanged.
//!
//! For an unrecognised server→client request (`id: Some(_)` + unknown method),
//! the forwarder responds with `{}` to avoid leaving codex hanging.

use std::collections::{HashMap, HashSet, VecDeque};
use std::io::{Read, Seek, SeekFrom};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use nexus_common::input_receipt::parse_rfc3339_timestamp;
use nexus_contracts::events::{ChildResolution, ChildStream, WsEvent};
use nexus_contracts::ids::SessionId;
use nexus_contracts::ports::EventSink;
use nexus_contracts::AgentUpdateKind;
use nexus_harness_core::{DecisionCancelReason, HookRecordPort};
use nexus_transcript::{sanitize_tool_str, ToolCallObservation, ToolCallPhase};
use serde_json::{json, Value};
use tokio::time::{Duration, Instant};

use super::approvals::{declined_response, is_operator_approval, ApprovalHandler};
use super::bridge::{
    rollout_file_identity, rollout_with_thread_id, thread_spawn_meta, ThreadSpawnMeta,
};
use super::client::CodexAppServerClient;
use super::hooks::{append_hook_record_best_effort, codex_notification_to_hook_record, now_ms};
use super::jsonrpc::CodexRpcError;
use super::protocol::method;
use super::provider_limit::{turn_error_is_structured_hold, turn_error_will_retry};
use super::questions::{CodexQuestionConfig, QuestionRelay};
use super::translate::{tool_call_observations, translate_codex, user_message_text};
use super::turn_completion::{CodexTurnTracker, RolloutUserMessageRow};

/// Observation-only event emitted for lineage-verified `NotificationRoute::Child(thread_id)`
/// lifecycle changes and main-thread background command/tool items (T-1184).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CodexChildEvent {
    Started {
        thread_id: String,
        who: Option<String>,
        task: Option<String>,
        model: Option<String>,
        started_at_ms: Option<i64>,
    },
    Ended {
        thread_id: String,
    },
    BackgroundTaskStarted {
        item_id: String,
        title: Option<String>,
        started_at_ms: Option<i64>,
    },
    BackgroundTaskEnded {
        item_id: String,
    },
}

/// Lightweight observer for lineage-verified child threads running inside a Codex app-server
/// forwarder.
pub trait CodexChildObserver: Send + Sync {
    fn observe_child(&self, session: &SessionId, event: CodexChildEvent);
    fn clear_children(&self, session: &SessionId);
}

#[derive(Debug, Default, Clone)]
struct PendingChildMeta {
    who: Option<String>,
    task: Option<String>,
    model: Option<String>,
    started_at_ms: Option<i64>,
}

impl PendingChildMeta {
    fn merge_from(&mut self, incoming: Self) {
        if self.who.is_none() {
            self.who = incoming.who;
        }
        if self.task.is_none() {
            self.task = incoming.task;
        }
        if self.model.is_none() {
            self.model = incoming.model;
        }
        match (self.started_at_ms, incoming.started_at_ms) {
            (None, Some(ts)) => self.started_at_ms = Some(ts),
            (Some(existing), Some(ts)) if ts < existing => self.started_at_ms = Some(ts),
            _ => {}
        }
    }
}

/// Bounded per-forwarder state that gates `CodexChildObserver` strictly on positive
/// `ChildResolution::LineageVerified` proof from `ChildLineage::identity`.
#[derive(Default)]
struct VerifiedChildState {
    pending: HashMap<String, PendingChildMeta>,
    observed_live: HashSet<String>,
}

/// Coalescing window: flush buffered Text deltas this long after the FIRST
/// delta in a run (fixed deadline — NOT re-armed on subsequent deltas).
const COALESCE_WINDOW: Duration = Duration::from_millis(50);
const RECEIPT_POLL_INTERVAL: Duration = Duration::from_millis(25);

#[derive(Debug)]
struct BufferedText {
    text: String,
    item_id: Option<String>,
}

impl BufferedText {
    fn from_data(data: &Value) -> Self {
        Self {
            text: data["text"].as_str().unwrap_or("").to_string(),
            item_id: data
                .get("itemId")
                .or_else(|| data.get("item_id"))
                .and_then(Value::as_str)
                .filter(|id| !id.is_empty())
                .map(str::to_string),
        }
    }

    fn into_data(self) -> Value {
        let mut data = json!({ "text": self.text });
        if let Some(item_id) = self.item_id {
            data["itemId"] = Value::String(item_id);
        }
        data
    }
}

/// Observation-only sink for Codex app-server tool-call phases.
///
/// Implementations must keep this side channel metadata-only: no store writes, no realtime bells,
/// no command intents, and no turn injection. The daemon implementation publishes into the bounded
/// gateway developer-event ring.
pub trait CodexToolObservationSink: Send + Sync {
    fn publish_tool_call(&self, session: &SessionId, observation: ToolCallObservation);
}

/// The approval method set — server→client requests that need a response.
fn is_approval_method(m: &str) -> bool {
    matches!(
        m,
        method::CMD_REQUEST_APPROVAL
            | method::FILE_REQUEST_APPROVAL
            | method::PERMISSIONS_REQUEST_APPROVAL
            | method::TOOL_REQUEST_USER_INPUT
    )
}

/// Which native thread the forwarder attributes to the owner session, and where subagent rollout
/// metas can be read for the other threads that share the app-server process.
///
/// Attribution is positive only: a notification reaches the parent's `agent.update` lane when its
/// `threadId` equals the bound main thread. Another thread goes to a child lane. A notification
/// without a thread id goes to the unresolved lane; absence of identity is never parent evidence.
#[derive(Clone, Default)]
pub struct CodexThreadScope {
    /// The bound main thread. `None` binds nothing: every notification is then unresolved.
    pub main_thread_id: Option<String>,
    /// `CODEX_HOME/sessions` root holding rollout files, for reading `thread_spawn` lineage of
    /// other threads. `None` disables lineage: foreign threads stay unresolved.
    pub rollout_root: Option<PathBuf>,
    /// Lineage lookup override. `None` uses the bounded rollout scan; fixtures inject a held or
    /// scripted resolver to pin that the parent's forwarding never waits on it.
    pub lineage: Option<LineageResolver>,
}

impl std::fmt::Debug for CodexThreadScope {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CodexThreadScope")
            .field("main_thread_id", &self.main_thread_id)
            .field("rollout_root", &self.rollout_root)
            .field("lineage", &self.lineage.as_ref().map(|_| "custom"))
            .finish()
    }
}

/// A lineage lookup: the `thread_spawn` meta of a thread under a rollout root. Runs on the
/// blocking pool; must be bounded on its own.
pub type LineageResolver =
    Arc<dyn Fn(&std::path::Path, &str) -> Option<ThreadSpawnMeta> + Send + Sync>;

impl CodexThreadScope {
    /// Scope bound by the bridge to the thread it resumed or started for the session.
    pub fn bound(main_thread_id: impl Into<String>, rollout_root: Option<PathBuf>) -> Self {
        CodexThreadScope {
            main_thread_id: Some(main_thread_id.into()),
            rollout_root,
            lineage: None,
        }
    }

    /// Replace the lineage lookup (fixtures only in practice).
    pub fn with_lineage_resolver(mut self, resolver: LineageResolver) -> Self {
        self.lineage = Some(resolver);
        self
    }

    /// Scope derived from the threads the client attached through its own requests: the first
    /// attached thread is the one the caller bound. Protocol-owned evidence, no inference.
    pub fn from_client(client: &CodexAppServerClient) -> Self {
        CodexThreadScope {
            main_thread_id: client.attached_threads().into_iter().next(),
            rollout_root: None,
            lineage: None,
        }
    }
}

/// Where one notification belongs, decided from its thread id and the scope alone.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NotificationRoute {
    /// The bound main thread: the parent's own stream.
    Main,
    /// Another thread in the same process: a child lane keyed by that thread id.
    Child(String),
    /// No positive ownership evidence: the unresolved lane, carrying the thread id when the
    /// notification had one but nothing was bound to compare it against.
    Unresolved { thread: Option<String> },
}

/// Native thread identity of one notification, in the shape the protocol owns for its method.
///
/// Runtime notifications (`item/*`, `turn/*`, `error`, `thread/tokenUsage/updated`,
/// `thread/compacted`) carry a flat `threadId`; only `thread/started` nests it as `thread.id`.
/// Any other shape, a non-string, an empty string, or a conflict between the two shapes is not
/// identity. Nothing is inferred from the shape the method does not own.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ThreadIdentity {
    Valid(String),
    Missing,
    Malformed,
}

/// Extract the protocol-owned thread identity of a notification. Pure.
pub fn notification_thread_identity(method: &str, params: &Value) -> ThreadIdentity {
    let flat = params.get("threadId");
    let nested = params.get("thread").and_then(|t| t.get("id"));
    let (owned, foreign) = if method == method::THREAD_STARTED {
        (nested, flat)
    } else {
        (flat, nested)
    };
    let Some(owned) = owned else {
        return ThreadIdentity::Missing;
    };
    let Some(id) = owned.as_str().filter(|id| !id.is_empty()) else {
        return ThreadIdentity::Malformed;
    };
    match foreign {
        Some(other) if other.as_str() != Some(id) => ThreadIdentity::Malformed,
        _ => ThreadIdentity::Valid(id.to_string()),
    }
}

/// Route a notification. Pure: the main thread must match exactly in the protocol-owned shape;
/// a missing or malformed identity never maps to the parent.
pub fn route_notification(
    scope: &CodexThreadScope,
    method: &str,
    params: &Value,
) -> NotificationRoute {
    match (
        notification_thread_identity(method, params),
        scope.main_thread_id.as_deref(),
    ) {
        (ThreadIdentity::Valid(thread), Some(main)) if thread == main => NotificationRoute::Main,
        (ThreadIdentity::Valid(thread), Some(_)) => NotificationRoute::Child(thread),
        (ThreadIdentity::Valid(thread), None) => NotificationRoute::Unresolved {
            thread: Some(thread),
        },
        (ThreadIdentity::Missing | ThreadIdentity::Malformed, _) => {
            NotificationRoute::Unresolved { thread: None }
        }
    }
}

/// Bounded number of parent hops walked through rollout metas when verifying lineage.
const MAX_LINEAGE_HOPS: usize = 8;
/// Retry a missing rollout meta after this many lookups of the same thread.
const LINEAGE_RETRY_EVERY: u32 = 64;

/// Threads a forwarder remembers lineage for (hits and misses together). Beyond this the
/// forwarder stops looking: further foreign threads stay unresolved, never parent.
const MAX_LINEAGE_CACHE: usize = 256;
/// Minimum spacing between two rollout lookups of one forwarder.
const LINEAGE_LOOKUP_INTERVAL: Duration = Duration::from_millis(250);

/// Per-forwarder, bounded lineage cache. Lineage enrichment never sits on the parent's forward
/// loop: an identity is built from what the cache knows right now, and at most one bounded
/// lookup is outstanding on the blocking pool at any time; its result is folded in on a later
/// notification without waiting. A child's first events may therefore be unresolved and later
/// ones lineage-verified.
struct ChildLineage {
    metas: HashMap<String, ThreadSpawnMeta>,
    misses: HashMap<String, u32>,
    pending: Option<(String, std::sync::mpsc::Receiver<Option<ThreadSpawnMeta>>)>,
    last_lookup: Option<Instant>,
    resolver: LineageResolver,
}

impl ChildLineage {
    fn new(resolver: LineageResolver) -> Self {
        ChildLineage {
            metas: HashMap::new(),
            misses: HashMap::new(),
            pending: None,
            last_lookup: None,
            resolver,
        }
    }

    fn known(&self) -> usize {
        self.metas.len() + self.misses.len()
    }

    /// Fold a finished lookup into the cache. Never waits.
    fn poll_pending(&mut self) {
        let Some((thread, rx)) = self.pending.take() else {
            return;
        };
        match rx.try_recv() {
            Ok(Some(meta)) => {
                self.metas.insert(thread.clone(), meta);
                self.misses.remove(&thread);
            }
            Ok(None) | Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                *self.misses.entry(thread).or_insert(0) += 1;
            }
            Err(std::sync::mpsc::TryRecvError::Empty) => self.pending = Some((thread, rx)),
        }
    }

    /// Start at most one outstanding lookup for `thread`, subject to the cache size, the retry
    /// cadence of earlier misses and the lookup interval. Never waits.
    fn request(&mut self, root: &std::path::Path, thread: &str) {
        if self.pending.is_some() || self.metas.contains_key(thread) {
            return;
        }
        let known = self.known();
        match self.misses.get_mut(thread) {
            Some(count) => {
                *count += 1;
                if !count.is_multiple_of(LINEAGE_RETRY_EVERY) {
                    return;
                }
            }
            None if known >= MAX_LINEAGE_CACHE => return,
            None => {}
        }
        if self
            .last_lookup
            .is_some_and(|at| at.elapsed() < LINEAGE_LOOKUP_INTERVAL)
        {
            return;
        }
        self.last_lookup = Some(Instant::now());
        let (tx, rx) = std::sync::mpsc::channel();
        let resolver = self.resolver.clone();
        let root = root.to_path_buf();
        let thread_owned = thread.to_string();
        tokio::task::spawn_blocking(move || {
            let _ = tx.send(resolver(&root, &thread_owned));
        });
        self.pending = Some((thread.to_string(), rx));
    }

    /// Identity of a foreign thread from what the cache knows now. Lineage is verified only when
    /// the declared parent chain walks to the bound main thread through cached metas; a missing
    /// hop requests a lookup and leaves the lane unresolved with the parent recorded.
    fn identity(
        &mut self,
        scope: &CodexThreadScope,
        thread: &str,
        generation: &str,
    ) -> ChildStream {
        self.poll_pending();
        let root = scope.main_thread_id.clone().unwrap_or_default();
        let locator = format!("codex:thread/{thread}@{generation}");
        let unresolved = |root: String| ChildStream {
            harness: "codex".into(),
            root,
            id: Some(thread.to_string()),
            locator: locator.clone(),
            parent: None,
            parent_ref: None,
            depth: None,
            resolution: ChildResolution::Unresolved,
            evidence: None,
        };
        let Some(rollout_root) = scope.rollout_root.as_deref() else {
            return unresolved(root);
        };
        let Some(meta) = self.metas.get(thread).cloned() else {
            self.request(rollout_root, thread);
            return unresolved(root);
        };
        let mut verified = false;
        let mut cursor = meta.parent_thread_id.clone();
        for _ in 0..MAX_LINEAGE_HOPS {
            if Some(cursor.as_str()) == scope.main_thread_id.as_deref() {
                verified = true;
                break;
            }
            match self.metas.get(&cursor).cloned() {
                Some(next) => cursor = next.parent_thread_id,
                None => {
                    self.request(rollout_root, &cursor);
                    break;
                }
            }
        }
        ChildStream {
            harness: "codex".into(),
            root,
            id: Some(thread.to_string()),
            locator,
            parent: Some(meta.parent_thread_id),
            parent_ref: None,
            depth: Some(meta.depth),
            resolution: if verified {
                ChildResolution::LineageVerified
            } else {
                ChildResolution::Unresolved
            },
            evidence: Some("rollout_meta.thread_spawn".into()),
        }
    }
}

/// Route one notification; when it is not the main thread's, emit it on the child lane and
/// report `true` so the caller skips every parent path (tool observations, turn authority,
/// accepted-input echo, text coalescing). Identical for the buffered and unbuffered seats.
#[allow(clippy::too_many_arguments)]
async fn divert_foreign(
    session: &SessionId,
    events: &dyn EventSink,
    scope: &CodexThreadScope,
    lineage: &mut ChildLineage,
    verified_children: &mut VerifiedChildState,
    generation: &str,
    seq: &mut u64,
    child_observer: Option<&dyn CodexChildObserver>,
    method: &str,
    params: &Value,
) -> bool {
    let route = route_notification(scope, method, params);
    if route == NotificationRoute::Main {
        return false;
    }
    forward_foreign(
        session,
        events,
        scope,
        lineage,
        verified_children,
        generation,
        seq,
        child_observer,
        route,
        method,
        params,
    )
    .await;
    true
}

/// Answer one native server request without blocking the notification reader.
///
/// T-473 ownership contract: an operator approval (command, file change, permissions) is put to
/// the parent session's operator only when its `threadId` is the bound main thread. A child,
/// foreign or unidentified thread never reaches parent authority; it is declined fail-closed.
/// Accepted requests are answered on a task owned by the forwarder, so a pending operator
/// decision never stalls parent or child notifications.
#[allow(clippy::too_many_arguments)]
fn dispatch_server_request(
    tasks: &mut tokio::task::JoinSet<()>,
    session: &SessionId,
    client: &Arc<CodexAppServerClient>,
    approvals: &Arc<dyn ApprovalHandler>,
    questions: Option<&QuestionRelay>,
    turn_tracker: &CodexTurnTracker,
    scope: &CodexThreadScope,
    id: Value,
    method_name: &str,
    params: &Value,
) {
    while tasks.try_join_next().is_some() {}
    if let (Some(relay), method::TOOL_REQUEST_USER_INPUT) = (questions, method_name) {
        let on_main_thread =
            route_notification(scope, method_name, params) == NotificationRoute::Main;
        relay.dispatch(tasks, session, client, on_main_thread, id, params);
        return;
    }
    // `Some(response)`: refused outside parent authority; `response` is the offered native
    // negative, or `None` when Codex offered none (nothing is written).
    let refused: Option<Option<Value>> = if is_operator_approval(method_name) {
        let route = route_notification(scope, method_name, params);
        (route != NotificationRoute::Main).then(|| {
            tracing::warn!(
                target: "nexus::codex_approvals",
                session = %session,
                method = method_name,
                ?route,
                "codex approval outside the bound main thread declined; never answered under parent authority"
            );
            declined_response(method_name, params)
        })
    } else {
        None
    };
    if refused.is_none() && is_approval_method(method_name) {
        // Admit in notification order before the answer task exists, so a later
        // `serverRequest/resolved` always finds it (no bounded early-resolution memory).
        approvals.admit(session, &id, method_name);
    }
    let session = session.clone();
    let client = client.clone();
    let approvals = approvals.clone();
    let turn_tracker = turn_tracker.clone();
    let method_name = method_name.to_string();
    let params = params.clone();
    tasks.spawn(async move {
        if let Some(refused) = refused {
            if let Some(result) = refused {
                if let Err(e) = client.respond(id, result).await {
                    tracing::warn!("codex forwarder: respond failed: {e}");
                }
            }
            return;
        }
        if is_approval_method(&method_name) {
            let Some(answer) = approvals
                .answer_with_audit(&session, &id, &method_name, &params)
                .await
            else {
                return;
            };
            let Some(audit) = answer.audit else {
                if let Err(e) = client.respond(id, answer.response).await {
                    tracing::warn!("codex forwarder: respond failed: {e}");
                }
                return;
            };
            if audit.is_resolved() {
                audit
                    .retire_before_write(DecisionCancelReason::Dismissed, "native:tui")
                    .await;
                return;
            }
            if turn_tracker.is_revoked() {
                audit
                    .retire_before_write(DecisionCancelReason::Disconnected, "system:revoked")
                    .await;
                return;
            }
            let mut write_attempted = false;
            let write_res = client
                .respond_with_admission(id, answer.response, |submit| {
                    if audit.is_resolved() || turn_tracker.is_revoked() {
                        return Err(CodexRpcError::NotAdmitted(
                            "codex approval resolved or revoked before write",
                        ));
                    }
                    write_attempted = true;
                    submit()
                })
                .await;
            match write_res {
                Ok(()) => audit.confirm_local_write().await,
                Err(CodexRpcError::NotAdmitted(_)) => {
                    let (reason, answered_by) = if audit.is_resolved() {
                        (DecisionCancelReason::Dismissed, "native:tui")
                    } else {
                        (DecisionCancelReason::Disconnected, "system:revoked")
                    };
                    audit.retire_before_write(reason, answered_by).await;
                }
                Err(_)
                    if !write_attempted && (audit.is_resolved() || turn_tracker.is_revoked()) =>
                {
                    let (reason, answered_by) = if audit.is_resolved() {
                        (DecisionCancelReason::Dismissed, "native:tui")
                    } else {
                        (DecisionCancelReason::Disconnected, "system:revoked")
                    };
                    audit.retire_before_write(reason, answered_by).await;
                }
                Err(err) => {
                    let reason = err.to_string();
                    tracing::warn!("codex forwarder: respond failed: {reason}");
                    audit.mark_delivery_unknown(&reason).await;
                }
            }
            return;
        }
        // Unknown server→client request: respond with {} to avoid hanging codex.
        tracing::debug!(
            "codex forwarder: unrecognised server-request method={method_name} — responding {{}}"
        );
        if let Err(e) = client.respond(id, json!({})).await {
            tracing::warn!("codex forwarder: respond failed: {e}");
        }
    });
}

/// `serverRequest/resolved`: Codex closed a pending native request.
fn note_server_request_resolved(
    session: &SessionId,
    approvals: &Arc<dyn ApprovalHandler>,
    questions: Option<&QuestionRelay>,
    scope: &CodexThreadScope,
    method_name: &str,
    params: &Value,
) {
    if method_name != method::SERVER_REQUEST_RESOLVED {
        return;
    }
    if let Some(request_id) = params.get("requestId") {
        approvals.resolved_elsewhere(session, request_id);
        if let Some(relay) = questions
            .filter(|_| route_notification(scope, method_name, params) == NotificationRoute::Main)
        {
            relay.resolved_elsewhere(request_id, params);
        }
    }
}

/// Emit one foreign (child or unresolved) notification into the child lane. Never touches the
/// parent's text buffer, tool observations or turn tracker.
///
/// The optional `child_observer` is invoked ONLY after `lineage.identity(...)` positively proves
/// `ChildResolution::LineageVerified` against the bound main thread; unresolved or unrelated
/// foreign threads on a shared app-server never publish a live subagent into the parent registry.
#[allow(clippy::too_many_arguments)]
async fn forward_foreign(
    session: &SessionId,
    events: &dyn EventSink,
    scope: &CodexThreadScope,
    lineage: &mut ChildLineage,
    verified_children: &mut VerifiedChildState,
    generation: &str,
    seq: &mut u64,
    child_observer: Option<&dyn CodexChildObserver>,
    route: NotificationRoute,
    method: &str,
    params: &Value,
) {
    let translated = translate_codex(method, params);
    let resolved_child = match &route {
        NotificationRoute::Child(thread) if child_observer.is_some() || translated.is_some() => {
            let child = lineage.identity(scope, thread, generation);
            if let Some(observer) = child_observer {
                observe_child_notification(
                    session,
                    observer,
                    verified_children,
                    thread,
                    &child,
                    method,
                    params,
                );
            }
            Some(child)
        }
        _ => None,
    };
    let Some(ev) = translated else {
        return;
    };
    *seq += 1;
    let (child, source_ref) = match route {
        NotificationRoute::Child(thread) => {
            let child =
                resolved_child.unwrap_or_else(|| lineage.identity(scope, &thread, generation));
            let source_ref = format!("codex:{thread}@{generation}#{seq}");
            (child, source_ref)
        }
        NotificationRoute::Unresolved { thread } => {
            let child = ChildStream {
                harness: "codex".into(),
                root: scope.main_thread_id.clone().unwrap_or_default(),
                id: thread.clone(),
                locator: format!("codex:{method}@{generation}#{seq}"),
                parent: None,
                parent_ref: None,
                depth: None,
                resolution: ChildResolution::Unresolved,
                evidence: None,
            };
            let source = thread.unwrap_or_else(|| method.to_string());
            (child, format!("codex:{source}@{generation}#{seq}"))
        }
        NotificationRoute::Main => return,
    };
    events
        .emit(WsEvent::ChildAgentUpdate {
            session_id: session.clone(),
            child,
            kind: ev.kind,
            source_ref,
            data: ev.data,
        })
        .await;
}

static FORWARDER_GEN_SEQ: AtomicU64 = AtomicU64::new(0);

fn forwarder_generation() -> String {
    let seq = FORWARDER_GEN_SEQ.fetch_add(1, Ordering::Relaxed) + 1;
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or_default();
    format!("{}-{nanos}-{seq}", std::process::id())
}

/// Spawn a task that reads `client`'s notification stream, translates every
/// codex notification via [`translate_codex`], coalesces consecutive `Text`
/// deltas with a fixed-deadline window, and emits the resulting
/// [`WsEvent`]s on `events`.
///
/// `client` must already be subscribed to the target thread. In the fresh headed bridge,
/// [`super::bridge::CodexBridge`] discovers the human TUI's rollout, calls `thread/resume` on this
/// second connection, binds the same connection for turn injection, and then passes it here.
///
/// Server→client approval requests (frames with `id: Some(_)`) are handled
/// inline via `approvals` before the notification path runs. The task exits
/// when the notifications channel closes.
pub fn spawn_codex_forwarder(
    session: SessionId,
    client: Arc<CodexAppServerClient>,
    events: Arc<dyn EventSink>,
    approvals: Arc<dyn ApprovalHandler>,
    turn_tracker: CodexTurnTracker,
) -> tokio::task::JoinHandle<()> {
    spawn_codex_forwarder_with_tool_observations(
        session,
        client,
        events,
        approvals,
        turn_tracker,
        None,
    )
}

/// Spawn a Codex app-server forwarder and optionally publish metadata-only tool-call observations.
///
/// The visible stream behavior is identical to [`spawn_codex_forwarder`]. The optional observation
/// sink receives `pre` events for command-output deltas once per item id and `post` events for
/// terminal tool item completions. Those observations are for developer-event subscribers only and
/// must never affect delivery, wake, or durable history.
pub fn spawn_codex_forwarder_with_tool_observations(
    session: SessionId,
    client: Arc<CodexAppServerClient>,
    events: Arc<dyn EventSink>,
    approvals: Arc<dyn ApprovalHandler>,
    turn_tracker: CodexTurnTracker,
    tool_observations: Option<Arc<dyn CodexToolObservationSink>>,
) -> tokio::task::JoinHandle<()> {
    let scope = CodexThreadScope::from_client(&client);
    spawn_codex_forwarder_scoped(
        session,
        client,
        events,
        approvals,
        turn_tracker,
        tool_observations,
        scope,
    )
}

/// Spawn a Codex forwarder with explicit thread attribution.
///
/// Only notifications on `scope.main_thread_id` reach the parent's `agent.update` lane, its tool
/// observations and its turn tracker. Notifications on another thread are emitted as
/// `child_agent.update` with lineage read from that thread's rollout meta under
/// `scope.rollout_root`; notifications without a thread id are emitted as unresolved. Foreign
/// notifications never flush or extend the parent's coalesced text and never settle its turn.
#[allow(clippy::too_many_arguments)]
pub fn spawn_codex_forwarder_scoped(
    session: SessionId,
    client: Arc<CodexAppServerClient>,
    events: Arc<dyn EventSink>,
    approvals: Arc<dyn ApprovalHandler>,
    turn_tracker: CodexTurnTracker,
    tool_observations: Option<Arc<dyn CodexToolObservationSink>>,
    scope: CodexThreadScope,
) -> tokio::task::JoinHandle<()> {
    spawn_codex_forwarder_with_questions(
        session,
        client,
        events,
        approvals,
        turn_tracker,
        tool_observations,
        scope,
        None,
    )
}

/// [`spawn_codex_forwarder_scoped`] that also puts synchronous Codex questions
/// (`item/tool/requestUserInput`) to the operator as `elicitation/create` forms (T-465).
/// `questions: None` keeps the legacy question response.
#[allow(clippy::too_many_arguments)]
pub fn spawn_codex_forwarder_with_questions(
    session: SessionId,
    client: Arc<CodexAppServerClient>,
    events: Arc<dyn EventSink>,
    approvals: Arc<dyn ApprovalHandler>,
    turn_tracker: CodexTurnTracker,
    tool_observations: Option<Arc<dyn CodexToolObservationSink>>,
    scope: CodexThreadScope,
    questions: Option<CodexQuestionConfig>,
) -> tokio::task::JoinHandle<()> {
    spawn_codex_forwarder_with_child_observer(
        session,
        client,
        events,
        approvals,
        turn_tracker,
        tool_observations,
        scope,
        questions,
        None,
    )
}

/// [`spawn_codex_forwarder_with_questions`] with an optional [`CodexChildObserver`] for child
/// thread lifecycle tracking.
#[allow(clippy::too_many_arguments)]
pub fn spawn_codex_forwarder_with_child_observer(
    session: SessionId,
    client: Arc<CodexAppServerClient>,
    events: Arc<dyn EventSink>,
    approvals: Arc<dyn ApprovalHandler>,
    turn_tracker: CodexTurnTracker,
    tool_observations: Option<Arc<dyn CodexToolObservationSink>>,
    scope: CodexThreadScope,
    questions: Option<CodexQuestionConfig>,
    child_observer: Option<Arc<dyn CodexChildObserver>>,
) -> tokio::task::JoinHandle<()> {
    spawn_codex_forwarder_with_hooks(
        session,
        client,
        events,
        approvals,
        turn_tracker,
        tool_observations,
        scope,
        questions,
        child_observer,
        None,
    )
}

/// [`spawn_codex_forwarder_with_child_observer`] with an optional record-first
/// [`HookRecordPort`] (`T-209` / `T-341`) that persists body-free Codex app-server lifecycle
/// listener records (`thread/started`, `turn/started`, `turn/completed`, `error`,
/// `thread/compacted`) on the bound main thread and settled elicitation audit records.
#[allow(clippy::too_many_arguments)]
pub fn spawn_codex_forwarder_with_hooks(
    session: SessionId,
    client: Arc<CodexAppServerClient>,
    events: Arc<dyn EventSink>,
    approvals: Arc<dyn ApprovalHandler>,
    turn_tracker: CodexTurnTracker,
    tool_observations: Option<Arc<dyn CodexToolObservationSink>>,
    scope: CodexThreadScope,
    questions: Option<CodexQuestionConfig>,
    child_observer: Option<Arc<dyn CodexChildObserver>>,
    hook_records: Option<Arc<dyn HookRecordPort>>,
) -> tokio::task::JoinHandle<()> {
    struct ChildObserverCleanup {
        session: SessionId,
        observer: Option<Arc<dyn CodexChildObserver>>,
    }
    impl Drop for ChildObserverCleanup {
        fn drop(&mut self) {
            if let Some(observer) = &self.observer {
                observer.clear_children(&self.session);
            }
        }
    }

    let question_relay = questions.map(|cfg| QuestionRelay::new(cfg, hook_records.clone()));
    let origin = client.origin_tracker();
    let native_ingress = origin.is_some();
    let turn_tracker = origin.unwrap_or(turn_tracker);
    if let (Some(thread_id), Some(root)) =
        (scope.main_thread_id.as_deref(), scope.rollout_root.as_ref())
    {
        turn_tracker.set_rollout_source(thread_id, Some(root.clone()), None);
    }
    tokio::spawn(async move {
        let _child_cleanup = ChildObserverCleanup {
            session: session.clone(),
            observer: child_observer.clone(),
        };
        let mut notes = client.notifications();
        let generation = forwarder_generation();
        let resolver: LineageResolver = scope
            .lineage
            .clone()
            .unwrap_or_else(|| Arc::new(thread_spawn_meta));
        let mut lineage = ChildLineage::new(resolver);
        let mut verified_children = VerifiedChildState::default();
        let mut foreign_seq: u64 = 0;
        let mut hook_listener_seq: u64 = 0;
        // Accumulated Text delta — None means no text is buffered.
        let mut text_buf: Option<BufferedText> = None;
        // Fixed flush deadline — set once when the FIRST Text delta is
        // buffered; NOT re-armed when subsequent deltas arrive.
        let mut flush_at: Option<Instant> = None;
        // Codex final `agentMessage` completions are snapshots, not deltas.
        // If we saw deltas for the same item id, skip the completion snapshot.
        let mut streamed_agent_messages = BoundedStringSet::new(MAX_TRACKED_CODEX_STREAM_ITEMS);
        // Codex command-output deltas repeat while a process streams. Publish the pre phase once
        // per native item id; terminal item/completed rows still publish their post phase.
        let mut started_tool_items = BoundedStringSet::new(MAX_TRACKED_CODEX_STREAM_ITEMS);
        // Active main-thread command/tool items tracked for shared background-work idleness (T-1184).
        let mut live_bg_items = TrackedMainBackgroundItems::new(MAX_TRACKED_CODEX_STREAM_ITEMS);
        // Remember sanitized command titles from `item/started` (`commandExecution`) so subsequent
        // `item/commandExecution/outputDelta` updates carry the actual command title while running.
        let mut started_command_titles = BoundedStringMap::new(MAX_TRACKED_CODEX_STREAM_ITEMS);
        // Fallback block ID tracker for Codex Text/Thinking deltas that arrive without a native itemId.
        let mut fallback_block: Option<(AgentUpdateKind, String)> = None;
        // Server requests answered off the reader task. Owned by this forwarder: when it ends or
        // is aborted (runtime retired), every pending answer is dropped and nothing is written
        // onto a replacement runtime.
        let mut server_requests: tokio::task::JoinSet<()> = tokio::task::JoinSet::new();
        let main_thread = scope.main_thread_id.clone();
        let rollout_wake = main_thread
            .as_deref()
            .map(|thread| turn_tracker.rollout_wake(thread));
        let mut rollout_tailer = Some(RolloutTailer::new(
            main_thread.clone(),
            scope.rollout_root.clone(),
        ));

        loop {
            if let Some(deadline) = flush_at {
                if deadline <= Instant::now() {
                    flush_text_buffer(&session, events.as_ref(), &mut text_buf, &mut flush_at)
                        .await;
                    continue;
                }
            }

            if let Some(thread_id) = main_thread.as_deref() {
                if turn_tracker.has_pending_rollout_receipt(thread_id) {
                    poll_and_confirm_rollout(
                        &session,
                        events.as_ref(),
                        &mut text_buf,
                        &mut flush_at,
                        &turn_tracker,
                        thread_id,
                        &mut rollout_tailer,
                    )
                    .await;
                }
            }

            let pending_rollout = main_thread
                .as_deref()
                .is_some_and(|thread| turn_tracker.has_pending_rollout_receipt(thread));
            let next_note = if pending_rollout {
                let wake_at = match flush_at {
                    Some(deadline) => deadline.min(Instant::now() + RECEIPT_POLL_INTERVAL),
                    None => Instant::now() + RECEIPT_POLL_INTERVAL,
                };
                if let Some(wake) = rollout_wake.as_ref() {
                    tokio::select! {
                        note = notes.recv() => Some(note),
                        _ = tokio::time::sleep_until(wake_at) => None,
                        _ = wake.notified() => None,
                    }
                } else {
                    tokio::select! {
                        note = notes.recv() => Some(note),
                        _ = tokio::time::sleep_until(wake_at) => None,
                    }
                }
            } else if let Some(deadline) = flush_at {
                match tokio::time::timeout_at(deadline, notes.recv()).await {
                    Ok(note) => Some(note),
                    Err(_elapsed) => None,
                }
            } else if let Some(wake) = rollout_wake.as_ref() {
                tokio::select! {
                    note = notes.recv() => Some(note),
                    _ = wake.notified() => None,
                }
            } else {
                Some(notes.recv().await)
            };

            let n = match next_note {
                None => {
                    if let Some(deadline) = flush_at {
                        if deadline <= Instant::now() {
                            flush_text_buffer(
                                &session,
                                events.as_ref(),
                                &mut text_buf,
                                &mut flush_at,
                            )
                            .await;
                        }
                    }
                    continue;
                }
                Some(None) => {
                    if let Some(thread_id) = main_thread.as_deref() {
                        if turn_tracker.has_pending_rollout_receipt(thread_id) {
                            poll_and_confirm_rollout(
                                &session,
                                events.as_ref(),
                                &mut text_buf,
                                &mut flush_at,
                                &turn_tracker,
                                thread_id,
                                &mut rollout_tailer,
                            )
                            .await;
                        }
                    }
                    flush_text_buffer(&session, events.as_ref(), &mut text_buf, &mut flush_at)
                        .await;
                    break;
                }
                Some(Some(n)) => n,
            };

            log_wire_notification(&session, &n.method, &n.params);
            // --- approval / server-request branch ---
            if let Some(id) = n.id.clone() {
                dispatch_server_request(
                    &mut server_requests,
                    &session,
                    &client,
                    &approvals,
                    question_relay.as_ref(),
                    &turn_tracker,
                    &scope,
                    id,
                    &n.method,
                    &n.params,
                );
                continue;
            }
            note_server_request_resolved(
                &session,
                &approvals,
                question_relay.as_ref(),
                &scope,
                &n.method,
                &n.params,
            );

            // Positive attribution first: a foreign notification is diverted to the child lane
            // before any parent path runs; the buffered text stays exactly as it is.
            if divert_foreign(
                &session,
                events.as_ref(),
                &scope,
                &mut lineage,
                &mut verified_children,
                &generation,
                &mut foreign_seq,
                child_observer.as_deref(),
                &n.method,
                &n.params,
            )
            .await
            {
                continue;
            }

            // Record-first (T-209 / T-341): persist body-free coarse lifecycle listener records
            // strictly on the positively attributed main thread before emitting stream updates.
            if let Some(rec_port) = hook_records.as_ref() {
                if let Some(record) = codex_notification_to_hook_record(
                    &n.method,
                    &n.params,
                    &session.0,
                    &session.0,
                    &generation,
                    hook_listener_seq + 1,
                    now_ms(),
                ) {
                    hook_listener_seq += 1;
                    append_hook_record_best_effort(rec_port, record, "codex listener").await;
                }
            }

            if let Some(thread_id) = main_thread.as_deref() {
                if turn_tracker.has_pending_rollout_receipt(thread_id) {
                    poll_and_confirm_rollout(
                        &session,
                        events.as_ref(),
                        &mut text_buf,
                        &mut flush_at,
                        &turn_tracker,
                        thread_id,
                        &mut rollout_tailer,
                    )
                    .await;
                }
            }

            publish_tool_observations(
                &session,
                tool_observations.as_deref(),
                &mut started_tool_items,
                &n.method,
                &n.params,
            );
            if !native_ingress {
                observe_turn_authority(&turn_tracker, &n.method, &n.params);
            }

            record_started_or_completed_command_title(
                &mut started_command_titles,
                &n.method,
                &n.params,
            );
            observe_main_background_item(
                &session,
                child_observer.as_deref(),
                &mut live_bg_items,
                &n.method,
                &n.params,
            );
            let Some(mut ev) = translate_codex(&n.method, &n.params) else {
                emit_accepted_if_turn_notification(&turn_tracker, &n.method, &n.params).await;
                continue;
            };
            enrich_command_output_delta_title(
                &started_command_titles,
                &n.method,
                &n.params,
                &mut ev,
            );

            emit_accepted_if_turn_notification(&turn_tracker, &n.method, &n.params).await;

            mark_delivery_receipt_if_needed(&turn_tracker, &n.params, &ev);

            if let Some(item_id) = agent_message_delta_id(&n.method, &n.params) {
                streamed_agent_messages.insert(item_id.to_string());
            }
            if let Some(item_id) = completed_agent_message_id(&n.method, &n.params) {
                if streamed_agent_messages.remove(item_id) {
                    flush_text_buffer(&session, events.as_ref(), &mut text_buf, &mut flush_at)
                        .await;
                    continue;
                }
            }
            if suppress_accepted_user_input_echo(&turn_tracker, &n.method, &n.params, &ev) {
                flush_text_buffer(&session, events.as_ref(), &mut text_buf, &mut flush_at).await;
                continue;
            }

            ensure_codex_event_id(&mut ev, &mut fallback_block);

            if ev.kind == AgentUpdateKind::Text {
                // Another Text delta — append to buffer.
                // IMPORTANT: do NOT update flush_at (fixed deadline).
                let incoming = BufferedText::from_data(&ev.data);
                match &mut text_buf {
                    Some(buf) if buf.item_id == incoming.item_id => {
                        buf.text.push_str(&incoming.text)
                    }
                    Some(_) => {
                        flush_text_buffer(&session, events.as_ref(), &mut text_buf, &mut flush_at)
                            .await;
                        text_buf = Some(incoming);
                        flush_at = Some(Instant::now() + COALESCE_WINDOW);
                    }
                    None => {
                        text_buf = Some(incoming);
                        flush_at = Some(Instant::now() + COALESCE_WINDOW);
                    }
                }
            } else {
                // Non-Text event — flush buffered text first, then emit event.
                flush_text_buffer(&session, events.as_ref(), &mut text_buf, &mut flush_at).await;
                events
                    .emit(WsEvent::AgentUpdate {
                        session_id: session.clone(),
                        kind: ev.kind,
                        data: ev.data,
                    })
                    .await;
                mark_turn_complete_if_needed(&turn_tracker, &n.method, &n.params);
            }
        }

        // Keep `client` alive for the task's lifetime so the connection stays open.
        drop(client);
    })
}

fn extract_child_start_meta(method_name: &str, params: &Value) -> Option<PendingChildMeta> {
    match method_name {
        method::THREAD_STARTED => {
            let thread = &params["thread"];
            Some(PendingChildMeta {
                who: extract_child_who(thread, params),
                task: extract_child_task(thread).or_else(|| extract_child_task(params)),
                model: extract_child_model(thread).or_else(|| extract_child_model(params)),
                started_at_ms: extract_timestamp_ms(thread.get("createdAt"))
                    .or_else(|| extract_timestamp_ms(params.get("createdAt"))),
            })
        }
        method::TURN_STARTED => {
            let turn = &params["turn"];
            Some(PendingChildMeta {
                who: extract_child_who(turn, params),
                task: extract_child_task(params).or_else(|| extract_child_task(turn)),
                model: extract_child_model(turn).or_else(|| extract_child_model(params)),
                started_at_ms: extract_timestamp_ms(turn.get("startedAt"))
                    .or_else(|| extract_timestamp_ms(params.get("startedAt"))),
            })
        }
        method::ITEM_STARTED => {
            let item = &params["item"];
            Some(PendingChildMeta {
                who: extract_child_who(item, params),
                task: bound_child_task(&user_message_text(item))
                    .or_else(|| extract_child_task(item))
                    .or_else(|| extract_child_task(params)),
                model: extract_child_model(item).or_else(|| extract_child_model(params)),
                started_at_ms: None,
            })
        }
        _ => None,
    }
}

fn observe_child_notification(
    session: &SessionId,
    observer: &dyn CodexChildObserver,
    state: &mut VerifiedChildState,
    thread_id: &str,
    child: &ChildStream,
    method_name: &str,
    params: &Value,
) {
    let is_end = matches!(method_name, method::TURN_COMPLETED | "thread/closed")
        || (matches!(method_name, method::TURN_FAILED | "turn/failed")
            && !turn_error_will_retry(params));

    if child.resolution != ChildResolution::LineageVerified {
        if is_end {
            state.pending.remove(thread_id);
            if state.observed_live.remove(thread_id) {
                observer.observe_child(
                    session,
                    CodexChildEvent::Ended {
                        thread_id: thread_id.to_string(),
                    },
                );
            }
            return;
        }
        if let Some(meta) = extract_child_start_meta(method_name, params) {
            if state.pending.contains_key(thread_id) || state.pending.len() < MAX_LINEAGE_CACHE {
                state
                    .pending
                    .entry(thread_id.to_string())
                    .or_default()
                    .merge_from(meta);
            }
        }
        return;
    }

    if is_end {
        state.pending.remove(thread_id);
        if state.observed_live.remove(thread_id) {
            observer.observe_child(
                session,
                CodexChildEvent::Ended {
                    thread_id: thread_id.to_string(),
                },
            );
        }
        return;
    }

    let start_meta = extract_child_start_meta(method_name, params);
    let is_active_delta = matches!(
        method_name,
        method::AGENT_MESSAGE_DELTA
            | method::REASONING_TEXT_DELTA
            | method::PLAN_DELTA
            | method::COMMAND_OUTPUT_DELTA
    );
    let already_live = state.observed_live.contains(thread_id);
    if start_meta.is_none() && !(is_active_delta && !already_live) {
        return;
    }

    let pending_meta = state.pending.remove(thread_id);
    let mut merged = pending_meta.unwrap_or_default();
    if let Some(meta) = start_meta {
        merged.merge_from(meta);
    }
    state.observed_live.insert(thread_id.to_string());
    observer.observe_child(
        session,
        CodexChildEvent::Started {
            thread_id: thread_id.to_string(),
            who: merged.who,
            task: merged.task,
            model: merged.model,
            started_at_ms: merged.started_at_ms,
        },
    );
}

fn non_empty_str(value: Option<&Value>) -> Option<String> {
    value
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

fn extract_child_who(primary: &Value, fallback: &Value) -> Option<String> {
    let nickname = non_empty_str(primary.get("agentNickname"))
        .or_else(|| non_empty_str(fallback.get("agentNickname")));
    let role = non_empty_str(primary.get("agentRole"))
        .or_else(|| non_empty_str(fallback.get("agentRole")))
        .or_else(|| non_empty_str(primary.get("role")));
    match (nickname, role) {
        (Some(n), Some(r)) if n != r => Some(format!("{n} ({r})")),
        (Some(n), _) => Some(n),
        (None, Some(r)) => Some(r),
        (None, None) => {
            non_empty_str(primary.get("name")).or_else(|| non_empty_str(fallback.get("name")))
        }
    }
}

fn extract_child_model(value: &Value) -> Option<String> {
    non_empty_str(value.get("model"))
        .or_else(|| non_empty_str(value.get("modelName")))
        .or_else(|| non_empty_str(value.pointer("/turn/model")))
}

fn extract_child_task(value: &Value) -> Option<String> {
    for key in ["preview", "title", "prompt", "task", "description"] {
        if let Some(text) = non_empty_str(value.get(key)).and_then(|s| bound_child_task(&s)) {
            return Some(text);
        }
    }
    if let Some(items) = value.get("input").and_then(Value::as_array) {
        for item in items {
            if let Some(text) = non_empty_str(item.get("text")).and_then(|s| bound_child_task(&s)) {
                return Some(text);
            }
        }
    }
    None
}

fn extract_timestamp_ms(value: Option<&Value>) -> Option<i64> {
    let raw = value?.as_i64()?;
    if raw <= 0 {
        return None;
    }
    // Codex app-server `createdAt` may be Unix seconds (~1.7e9) or milliseconds (~1.7e12).
    if raw < 10_000_000_000 {
        raw.checked_mul(1_000)
    } else {
        Some(raw)
    }
}

fn bound_child_task(raw: &str) -> Option<String> {
    let collapsed = raw.split_whitespace().collect::<Vec<_>>().join(" ");
    if collapsed.is_empty() {
        return None;
    }
    if collapsed.chars().count() <= 160 {
        return Some(collapsed);
    }
    let mut s: String = collapsed.chars().take(159).collect();
    s.push('…');
    Some(s)
}

const MAX_TRACKED_CODEX_STREAM_ITEMS: usize = 2_048;

struct BoundedStringSet {
    entries: HashSet<String>,
    order: VecDeque<String>,
    cap: usize,
}

impl BoundedStringSet {
    fn new(cap: usize) -> Self {
        Self {
            entries: HashSet::new(),
            order: VecDeque::new(),
            cap: cap.max(1),
        }
    }

    fn insert(&mut self, value: String) -> bool {
        if !self.entries.insert(value.clone()) {
            return false;
        }
        self.order.push_back(value);
        while self.entries.len() > self.cap {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            self.entries.remove(&oldest);
        }
        true
    }

    fn remove(&mut self, value: &str) -> bool {
        if !self.entries.remove(value) {
            return false;
        }
        if self.order.len() > self.cap.saturating_mul(2) {
            self.order.retain(|item| self.entries.contains(item));
        }
        true
    }
}

struct BoundedStringMap {
    entries: HashMap<String, String>,
    order: VecDeque<String>,
    cap: usize,
}

impl BoundedStringMap {
    fn new(cap: usize) -> Self {
        Self {
            entries: HashMap::new(),
            order: VecDeque::new(),
            cap: cap.max(1),
        }
    }

    fn insert(&mut self, key: String, value: String) {
        if self.entries.insert(key.clone(), value).is_none() {
            self.order.push_back(key);
        }
        while self.entries.len() > self.cap {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            self.entries.remove(&oldest);
        }
    }

    fn get(&self, key: &str) -> Option<&str> {
        self.entries.get(key).map(String::as_str)
    }

    fn remove(&mut self, key: &str) {
        if self.entries.remove(key).is_some() && self.order.len() > self.cap.saturating_mul(2) {
            self.order.retain(|item| self.entries.contains_key(item));
        }
    }
}

fn record_started_or_completed_command_title(
    titles: &mut BoundedStringMap,
    method: &str,
    params: &Value,
) {
    let Some(item) = params.get("item") else {
        return;
    };
    let Some(id) = item
        .get("id")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
    else {
        return;
    };
    if method == method::ITEM_STARTED {
        if matches!(
            item.get("type").and_then(Value::as_str),
            Some("commandExecution" | "CommandExecution")
        ) {
            if let Some(command) = item
                .get("command")
                .and_then(Value::as_str)
                .filter(|cmd| !cmd.is_empty())
            {
                titles.insert(id.to_string(), sanitize_tool_str(command));
            }
        }
    } else if method == method::ITEM_COMPLETED {
        titles.remove(id);
    }
}

struct TrackedMainBackgroundItems {
    entries: HashMap<String, Option<String>>,
    order: VecDeque<String>,
    cap: usize,
}

impl TrackedMainBackgroundItems {
    fn new(cap: usize) -> Self {
        Self {
            entries: HashMap::new(),
            order: VecDeque::new(),
            cap: cap.max(1),
        }
    }

    fn insert(&mut self, item_id: String, turn_id: Option<String>) -> Vec<String> {
        let mut evicted = Vec::new();
        if self.entries.insert(item_id.clone(), turn_id).is_none() {
            self.order.push_back(item_id);
        }
        while self.entries.len() > self.cap {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            if self.entries.remove(&oldest).is_some() {
                evicted.push(oldest);
            }
        }
        evicted
    }

    fn remove(&mut self, item_id: &str) -> bool {
        if self.entries.remove(item_id).is_none() {
            return false;
        }
        if self.order.len() > self.cap.saturating_mul(2) {
            self.order.retain(|item| self.entries.contains_key(item));
        }
        true
    }

    fn drain_for_turn(&mut self, turn_id: Option<&str>) -> Vec<String> {
        let Some(target) = turn_id else {
            return self.drain_all();
        };
        let mut drained = Vec::new();
        let mut kept = VecDeque::new();
        while let Some(id) = self.order.pop_front() {
            match self.entries.get(&id) {
                Some(Some(recorded)) if recorded == target => {
                    self.entries.remove(&id);
                    drained.push(id);
                }
                Some(None) => {
                    self.entries.remove(&id);
                    drained.push(id);
                }
                Some(Some(_)) => {
                    kept.push_back(id);
                }
                None => {}
            }
        }
        self.order = kept;
        drained
    }

    fn drain_all(&mut self) -> Vec<String> {
        let mut drained = Vec::new();
        while let Some(id) = self.order.pop_front() {
            if self.entries.remove(&id).is_some() {
                drained.push(id);
            }
        }
        for (id, _) in self.entries.drain() {
            drained.push(id);
        }
        drained
    }
}

fn observe_main_background_item(
    session: &SessionId,
    observer: Option<&dyn CodexChildObserver>,
    live_bg_items: &mut TrackedMainBackgroundItems,
    method_name: &str,
    params: &Value,
) {
    let Some(observer) = observer else {
        return;
    };
    let end_items = |items: Vec<String>| {
        for id in items {
            observer.observe_child(
                session,
                CodexChildEvent::BackgroundTaskEnded { item_id: id },
            );
        }
    };
    match method_name {
        method::THREAD_ARCHIVED | method::THREAD_CLOSED | method::LEGACY_TURN_ABORTED => {
            end_items(live_bg_items.drain_all());
            return;
        }
        method::THREAD_STATUS_CHANGED => {
            if matches!(
                params.pointer("/status/type").and_then(Value::as_str),
                Some("idle" | "systemError" | "notLoaded")
            ) {
                end_items(live_bg_items.drain_all());
            }
            return;
        }
        m if (m == method::TURN_FAILED || m == "turn/failed") => {
            if !turn_error_will_retry(params) {
                end_items(live_bg_items.drain_all());
            }
            return;
        }
        method::TURN_COMPLETED | method::LEGACY_TASK_COMPLETE => {
            end_items(live_bg_items.drain_for_turn(notification_turn_id(params)));
            return;
        }
        _ => {}
    }
    let Some(item) = params.get("item") else {
        return;
    };
    let Some(item_id) = item
        .get("id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|id| !id.is_empty())
    else {
        return;
    };
    if method_name == method::ITEM_STARTED {
        let item_type = item.get("type").and_then(Value::as_str);
        if matches!(
            item_type,
            Some(
                "commandExecution"
                    | "CommandExecution"
                    | "mcpToolCall"
                    | "McpToolCall"
                    | "dynamicToolCall"
                    | "DynamicToolCall"
            )
        ) {
            let title = item
                .get("command")
                .or_else(|| item.get("tool"))
                .or_else(|| item.get("name"))
                .and_then(Value::as_str)
                .map(sanitize_tool_str)
                .and_then(|raw| bound_child_task(&raw));
            let turn_id = notification_turn_id(params).map(str::to_string);
            let evicted = live_bg_items.insert(item_id.to_string(), turn_id);
            end_items(evicted);
            observer.observe_child(
                session,
                CodexChildEvent::BackgroundTaskStarted {
                    item_id: item_id.to_string(),
                    title,
                    started_at_ms: i64::try_from(now_ms()).ok(),
                },
            );
        }
    } else if method_name == method::ITEM_COMPLETED && live_bg_items.remove(item_id) {
        observer.observe_child(
            session,
            CodexChildEvent::BackgroundTaskEnded {
                item_id: item_id.to_string(),
            },
        );
    }
}

fn enrich_command_output_delta_title(
    titles: &BoundedStringMap,
    method: &str,
    params: &Value,
    ev: &mut nexus_agent::StreamEvent,
) {
    if method != method::COMMAND_OUTPUT_DELTA || ev.kind != AgentUpdateKind::ToolCall {
        return;
    }
    if params
        .get("command")
        .and_then(Value::as_str)
        .is_some_and(|cmd| !cmd.is_empty())
    {
        return;
    }
    let Some(id) = params
        .get("itemId")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
    else {
        return;
    };
    if let Some(title) = titles.get(id) {
        if let Some(obj) = ev.data.as_object_mut() {
            obj.insert("title".to_string(), Value::String(title.to_string()));
        }
    }
}

fn publish_tool_observations(
    session: &SessionId,
    sink: Option<&dyn CodexToolObservationSink>,
    started_tool_items: &mut BoundedStringSet,
    method: &str,
    params: &Value,
) {
    let Some(sink) = sink else {
        return;
    };
    for observation in tool_call_observations(method, params) {
        match observation.phase {
            ToolCallPhase::Pre => {
                if let Some(id) = observation.tool_call_id.as_deref() {
                    if !started_tool_items.insert(id.to_string()) {
                        continue;
                    }
                }
            }
            ToolCallPhase::Post => {
                if let Some(id) = observation.tool_call_id.as_deref() {
                    started_tool_items.remove(id);
                }
            }
        }
        sink.publish_tool_call(session, observation);
    }
}

async fn flush_text_buffer(
    session: &SessionId,
    events: &dyn EventSink,
    text_buf: &mut Option<BufferedText>,
    flush_at: &mut Option<Instant>,
) {
    let Some(buf) = text_buf.take() else {
        *flush_at = None;
        return;
    };
    *flush_at = None;
    events
        .emit(WsEvent::AgentUpdate {
            session_id: session.clone(),
            kind: AgentUpdateKind::Text,
            data: buf.into_data(),
        })
        .await;
}

fn agent_message_delta_id<'a>(method: &str, params: &'a Value) -> Option<&'a str> {
    (method == method::AGENT_MESSAGE_DELTA)
        .then(|| params.get("itemId").and_then(Value::as_str))
        .flatten()
}

fn completed_agent_message_id<'a>(method: &str, params: &'a Value) -> Option<&'a str> {
    if method != method::ITEM_COMPLETED {
        return None;
    }
    let item = params.get("item")?;
    (item.get("type").and_then(Value::as_str) == Some("agentMessage"))
        .then(|| item.get("id").and_then(Value::as_str))
        .flatten()
}

/// Log one debug line per received notification with actual protocol methods and IDs.
/// Enable with
/// `RUST_LOG=nexus_harness_codex=debug`; silent otherwise.
fn log_wire_notification(session: &SessionId, method: &str, params: &Value) {
    // Field values are computed OUTSIDE the macro: `tracing`'s field syntax resolves
    // bare `Value` to its own trait inside the expansion.
    let thread_id = params
        .get("threadId")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("");
    let turn_id = notification_turn_id(params).unwrap_or("");
    tracing::debug!(
        target: "nexus_harness_codex::wire",
        session = %session.0,
        method = %method,
        thread_id = %thread_id,
        turn_id = %turn_id,
        "codex notification"
    );
}

/// Extract the turn id from a server notification, tolerating both wire shapes:
/// `item/*` and `error` notifications carry a top-level `turnId`, while `turn/started`
/// and `turn/completed` nest it as `turn.id` (codex 0.144.x, ServerNotification.json).
/// Reading only the top-level field made every `turn/completed` invisible to the turn
/// tracker — codex deliveries then always burned the full completion timeout.
fn notification_turn_id(params: &Value) -> Option<&str> {
    params
        .get("turnId")
        .and_then(Value::as_str)
        .or_else(|| params.get("turn")?.get("id").and_then(Value::as_str))
        .or_else(|| params.get("turn_id").and_then(Value::as_str))
        .or_else(|| params.get("msg")?.get("turn_id").and_then(Value::as_str))
        .filter(|id| !id.is_empty())
}

fn mark_turn_complete_if_needed(tracker: &CodexTurnTracker, method: &str, params: &Value) {
    if method != method::TURN_COMPLETED && method != method::TURN_FAILED {
        return;
    }
    let Some(thread_id) = params.get("threadId").and_then(Value::as_str) else {
        return;
    };
    let Some(turn_id) = notification_turn_id(params) else {
        return;
    };
    if method == method::TURN_FAILED {
        if turn_error_will_retry(params) {
            return;
        }
        if turn_error_is_structured_hold(params) {
            tracker.settle_failure(thread_id, turn_id, params.clone());
            return;
        }
    }
    tracker.settle_completion(thread_id, turn_id);
}

fn mark_delivery_receipt_if_needed(
    tracker: &CodexTurnTracker,
    params: &Value,
    event: &nexus_agent::StreamEvent,
) {
    if !matches!(
        event.kind,
        AgentUpdateKind::Text
            | AgentUpdateKind::Thinking
            | AgentUpdateKind::ToolCall
            | AgentUpdateKind::Plan
    ) {
        return;
    }
    let (Some(thread_id), Some(turn_id)) = (
        params.get("threadId").and_then(Value::as_str),
        notification_turn_id(params),
    ) else {
        return;
    };
    tracker.observe_delivery_receipt(thread_id, turn_id);
}

fn observe_turn_authority(tracker: &CodexTurnTracker, method: &str, params: &Value) {
    let Some(thread_id) = params.get("threadId").and_then(Value::as_str) else {
        return;
    };
    if method == method::TOKEN_USAGE_UPDATED {
        return;
    }
    match method {
        method::THREAD_STATUS_CHANGED => {
            if matches!(
                params.pointer("/status/type").and_then(Value::as_str),
                Some("idle" | "systemError" | "notLoaded")
            ) {
                if let Some(active) = tracker.active_turn_id(thread_id) {
                    tracker.observe_terminal_turn(thread_id, &active);
                }
            }
            return;
        }
        method::THREAD_ARCHIVED | method::THREAD_CLOSED => {
            if let Some(active) = tracker.active_turn_id(thread_id) {
                tracker.observe_terminal_turn(thread_id, &active);
            }
            return;
        }
        _ => {}
    }
    let is_terminal = method == method::TURN_COMPLETED
        || method == method::LEGACY_TASK_COMPLETE
        || method == method::LEGACY_TURN_ABORTED
        || (method == method::TURN_FAILED && !turn_error_will_retry(params));
    let Some(turn_id) = notification_turn_id(params) else {
        if is_terminal {
            if let Some(active) = tracker.active_turn_id(thread_id) {
                tracker.observe_terminal_turn(thread_id, &active);
            }
        }
        return;
    };
    if is_terminal {
        // Routing truth follows the consumed native terminal, not the completion of display
        // writes. Receipt/waiter settlement remains after accepted events and ordered output.
        tracker.observe_terminal_turn(thread_id, turn_id);
    } else {
        tracker.observe_active_turn(thread_id, turn_id);
    }
}

async fn emit_accepted_if_turn_notification(
    tracker: &CodexTurnTracker,
    _method: &str,
    params: &Value,
) {
    let Some(turn_id) = notification_turn_id(params) else {
        return;
    };
    let Some(thread_id) = params.get("threadId").and_then(Value::as_str) else {
        return;
    };
    tracker
        .emit_next_accepted_event_for_thread(thread_id, Some(turn_id))
        .await;
}

struct RolloutTailer {
    thread_id: Option<String>,
    rollout_root: Option<PathBuf>,
    path: Option<PathBuf>,
    file_id: Option<String>,
    offset: u64,
    partial: Vec<u8>,
}

impl RolloutTailer {
    fn new(thread_id: Option<String>, rollout_root: Option<PathBuf>) -> Self {
        Self {
            thread_id,
            rollout_root,
            path: None,
            file_id: None,
            offset: 0,
            partial: Vec::new(),
        }
    }

    fn poll_sync(
        &mut self,
        min_offset: u64,
        min_file_id: Option<&str>,
        known_path: Option<PathBuf>,
    ) -> Vec<RolloutUserMessageRow> {
        let Some(thread_id) = self.thread_id.as_deref() else {
            return Vec::new();
        };
        if self.path.is_none() {
            let discovered = known_path.or_else(|| {
                self.rollout_root
                    .as_deref()
                    .and_then(|root| rollout_with_thread_id(root, thread_id))
            });
            let Some(path) = discovered else {
                return Vec::new();
            };
            let Ok(meta) = std::fs::symlink_metadata(&path) else {
                return Vec::new();
            };
            if !meta.file_type().is_file() {
                return Vec::new();
            }
            let fid = rollout_file_identity(&meta);
            let len = meta.len();
            self.offset = if min_file_id.is_some_and(|before| before == fid) {
                min_offset.min(len)
            } else {
                0
            };
            self.path = Some(path);
            self.file_id = Some(fid);
            self.partial.clear();
        }

        let Some(path) = self.path.as_ref() else {
            return Vec::new();
        };
        let Ok(meta) = std::fs::symlink_metadata(path) else {
            self.path = None;
            self.file_id = None;
            self.offset = 0;
            self.partial.clear();
            return Vec::new();
        };
        if !meta.file_type().is_file() {
            self.path = None;
            self.file_id = None;
            self.offset = 0;
            self.partial.clear();
            return Vec::new();
        }
        let fid = rollout_file_identity(&meta);
        let len = meta.len();
        if self.file_id.as_deref() != Some(fid.as_str()) || len < self.offset {
            self.file_id = Some(fid);
            self.offset = 0;
            self.partial.clear();
        }
        if self.partial.is_empty()
            && min_file_id.is_some_and(|before| Some(before) == self.file_id.as_deref())
            && min_offset > self.offset
        {
            self.offset = min_offset.min(len);
        }
        if len == self.offset {
            return Vec::new();
        }

        let Ok(file) = std::fs::File::open(path) else {
            return Vec::new();
        };
        let mut file = file;
        if file.seek(SeekFrom::Start(self.offset)).is_err() {
            return Vec::new();
        }
        const MAX_ROLLOUT_CHUNK_BYTES: u64 = 4 * 1024 * 1024;
        let mut chunk = Vec::new();
        if file
            .take(MAX_ROLLOUT_CHUNK_BYTES)
            .read_to_end(&mut chunk)
            .is_err()
            || chunk.is_empty()
        {
            return Vec::new();
        }
        self.offset += chunk.len() as u64;
        self.partial.extend_from_slice(&chunk);
        let buffer_start = self.offset - self.partial.len() as u64;

        let mut out = Vec::new();
        let mut consumed = 0usize;
        while let Some(rel_nl) = self.partial[consumed..].iter().position(|&b| b == b'\n') {
            let line_end_idx = consumed + rel_nl;
            let raw = &self.partial[consumed..line_end_idx];
            let line = raw.strip_suffix(b"\r").unwrap_or(raw);
            let end_offset = buffer_start + (line_end_idx as u64) + 1;
            consumed = line_end_idx + 1;
            if let Some(row) = rollout_user_message_row(line, end_offset, self.file_id.clone()) {
                out.push(row);
            }
        }
        if consumed > 0 {
            self.partial.drain(..consumed);
        }
        out
    }
}

pub(super) fn rollout_user_message_row(
    line: &[u8],
    end_offset: u64,
    file_id: Option<String>,
) -> Option<RolloutUserMessageRow> {
    let value: Value = serde_json::from_slice(line).ok()?;
    if value.get("type").and_then(Value::as_str) != Some("event_msg") {
        return None;
    }
    let payload = value.get("payload")?;
    let raw_timestamp = value
        .get("timestamp")
        .and_then(Value::as_str)
        .or_else(|| payload.get("timestamp").and_then(Value::as_str))
        .map(str::to_string);
    let timestamp = raw_timestamp.as_deref().and_then(parse_rfc3339_timestamp);
    let turn_id = payload
        .get("turn_id")
        .or_else(|| payload.get("turnId"))
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
        .map(str::to_string);
    let thread_id = payload
        .get("thread_id")
        .or_else(|| payload.get("threadId"))
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
        .map(str::to_string);

    match payload.get("type").and_then(Value::as_str)? {
        "user_message" => {
            let message = payload.get("message").and_then(Value::as_str)?;
            if message.is_empty() {
                return None;
            }
            let id = value
                .get("id")
                .and_then(Value::as_str)
                .or_else(|| payload.get("id").and_then(Value::as_str))
                .filter(|id| !id.is_empty())
                .map(str::to_string);
            Some(RolloutUserMessageRow {
                id,
                text: message.to_string(),
                raw_timestamp,
                timestamp,
                end_offset,
                file_id,
                turn_id,
                thread_id,
            })
        }
        "item_completed" => {
            let item = payload.get("item")?;
            if !matches!(
                item.get("type").and_then(Value::as_str),
                Some("UserMessage" | "userMessage")
            ) {
                return None;
            }
            let text = user_message_text(item);
            if text.is_empty() {
                return None;
            }
            let id = item
                .get("id")
                .and_then(Value::as_str)
                .or_else(|| payload.get("id").and_then(Value::as_str))
                .or_else(|| value.get("id").and_then(Value::as_str))
                .filter(|id| !id.is_empty())
                .map(str::to_string);
            Some(RolloutUserMessageRow {
                id,
                text,
                raw_timestamp,
                timestamp,
                end_offset,
                file_id,
                turn_id,
                thread_id,
            })
        }
        _ => None,
    }
}

async fn poll_and_confirm_rollout(
    session: &SessionId,
    events: &dyn EventSink,
    text_buf: &mut Option<BufferedText>,
    flush_at: &mut Option<Instant>,
    tracker: &CodexTurnTracker,
    thread_id: &str,
    rollout_tailer: &mut Option<RolloutTailer>,
) {
    let Some((min_offset, min_file_id)) = tracker.min_pending_rollout_snapshot(thread_id) else {
        return;
    };
    let Some(mut tailer) = rollout_tailer.take() else {
        return;
    };
    let (tracker_root, known_path) = tracker.rollout_source(thread_id);
    if tailer.rollout_root.is_none() && tracker_root.is_some() {
        tailer.rollout_root = tracker_root;
    }
    let result = tokio::task::spawn_blocking(move || {
        let rows = tailer.poll_sync(min_offset, min_file_id.as_deref(), known_path);
        (tailer, rows)
    })
    .await;
    let Ok((tailer, rows)) = result else {
        return;
    };
    *rollout_tailer = Some(tailer);
    if rows.is_empty() {
        return;
    }
    let mut confirmed = Vec::new();
    for row in rows {
        confirmed.extend(tracker.take_rollout_user_message_row(thread_id, &row));
    }
    if confirmed.is_empty() {
        return;
    }
    flush_text_buffer(session, events, text_buf, flush_at).await;
    for (turn_id, receipt_kind, submitted) in confirmed {
        tracker
            .emit_native_user_input_accepted_event_with_kind(
                thread_id,
                turn_id.as_deref().unwrap_or(""),
                &receipt_kind,
                &submitted,
            )
            .await;
        if let Some(turn_id) = turn_id {
            tracker.observe_accepted_user_input_echo_with_kind(
                thread_id,
                &turn_id,
                &receipt_kind,
                &submitted,
            );
        }
    }
}

fn suppress_accepted_user_input_echo(
    tracker: &CodexTurnTracker,
    method: &str,
    params: &Value,
    event: &nexus_agent::StreamEvent,
) -> bool {
    if method != method::ITEM_COMPLETED || event.kind != AgentUpdateKind::UserInput {
        return false;
    }
    let Some(item) = params.get("item") else {
        return false;
    };
    if !matches!(
        item.get("type").and_then(Value::as_str),
        Some("userMessage" | "UserMessage")
    ) {
        return false;
    }
    let (Some(thread_id), Some(turn_id)) = (
        params.get("threadId").and_then(Value::as_str),
        params.get("turnId").and_then(Value::as_str),
    ) else {
        return false;
    };
    // Inspect the native record before projection can omit large input.
    let text = user_message_text(item);
    if text.is_empty() {
        return false;
    }
    tracker.suppress_user_message_notification(thread_id, turn_id, &text)
}

fn ensure_codex_event_id(
    ev: &mut nexus_agent::StreamEvent,
    fallback_block: &mut Option<(AgentUpdateKind, String)>,
) {
    match ev.kind {
        AgentUpdateKind::Text | AgentUpdateKind::Thinking => {
            let has_id = ev
                .data
                .get("itemId")
                .or_else(|| ev.data.get("item_id"))
                .and_then(Value::as_str)
                .map(str::trim)
                .is_some_and(|id| !id.is_empty());
            if has_id {
                *fallback_block = None;
            } else {
                let id = match fallback_block {
                    Some((kind, id)) if *kind == ev.kind => id.clone(),
                    _ => {
                        let prefix = if ev.kind == AgentUpdateKind::Text {
                            "codex_msg"
                        } else {
                            "codex_thought"
                        };
                        let id = format!("{prefix}_{}", uuid::Uuid::new_v4().simple());
                        *fallback_block = Some((ev.kind, id.clone()));
                        id
                    }
                };
                if let Value::Object(obj) = &mut ev.data {
                    obj.insert("itemId".into(), Value::String(id));
                }
            }
        }
        AgentUpdateKind::UserInput => {
            *fallback_block = None;
            let has_id = ev
                .data
                .get("clientMessageId")
                .or_else(|| ev.data.get("client_message_id"))
                .and_then(Value::as_str)
                .map(str::trim)
                .is_some_and(|id| !id.is_empty());
            if !has_id {
                if let Value::Object(obj) = &mut ev.data {
                    obj.insert(
                        "clientMessageId".into(),
                        Value::String(format!("codex_user_{}", uuid::Uuid::new_v4().simple())),
                    );
                }
            }
        }
        AgentUpdateKind::Commands
        | AgentUpdateKind::Compaction
        | AgentUpdateKind::DeliveryStatus => {}
        AgentUpdateKind::ToolCall | AgentUpdateKind::Plan | AgentUpdateKind::TurnEnd => {
            *fallback_block = None;
        }
    }
}
