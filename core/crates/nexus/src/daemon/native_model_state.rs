//! Model-reporting, catalog-cache, and native turn-ancestry state for `claude_native_forwarder`.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use nexus_harness_claude::native::{
    model_catalog::{ClaudeProbeContext, ModelCatalog},
    model_reporting::{CapturedClaudeResponseSource, ClaudeTranscriptCheckpoint},
    transcript::ClaudeHookRecord,
    turn_observation::{ClaudeNativeTurnRecord, ClaudeNativeTurnRecordKind},
};
use serde_json::Value;

use super::claude_native_forwarder::ClaudeTurnCompletion;

const MODEL_CATALOG_RETRY_BASE: Duration = Duration::from_secs(10);
const MODEL_CATALOG_RETRY_MAX: Duration = Duration::from_secs(300);

#[derive(Debug)]
pub(super) struct ModelCatalogCache {
    pub(super) cached: Option<ModelCatalog>,
    pub(super) consecutive_failures: u32,
    pub(super) retry_not_before: Option<Instant>,
    pub(super) retry_base: Duration,
    pub(super) retry_max: Duration,
}

impl Default for ModelCatalogCache {
    fn default() -> Self {
        Self {
            cached: None,
            consecutive_failures: 0,
            retry_not_before: None,
            retry_base: MODEL_CATALOG_RETRY_BASE,
            retry_max: MODEL_CATALOG_RETRY_MAX,
        }
    }
}

impl ModelCatalogCache {
    pub(super) fn record_failure(&mut self, now: Instant) {
        let shift = self.consecutive_failures.min(31);
        let factor = 1u32.checked_shl(shift).unwrap_or(u32::MAX);
        let delay = self.retry_base.saturating_mul(factor).min(self.retry_max);
        self.consecutive_failures = self.consecutive_failures.saturating_add(1);
        self.retry_not_before = Some(now + delay);
    }
}

/// Active model + effort decoded from one exact `statusline.json` snapshot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct StatuslineActiveModel {
    pub native_session_id: String,
    pub model_id: String,
    pub display_name: Option<String>,
    pub effort: Option<String>,
    pub observed_at: i64,
}

/// Only one hook-open prompt's post-admission root ancestry. Capacity exhaustion fails closed;
/// no node eviction can turn an old native message into a fresh interruption witness.
#[derive(Default)]
pub(super) struct ClaudeTurnAncestry {
    pub(super) prompt_id: Option<String>,
    pub(super) nodes: HashMap<String, ClaudeTurnAncestor>,
    pub(super) seen_message_ids: HashSet<String>,
    pub(super) parents_with_children: HashSet<String>,
    pub(super) bytes: usize,
    pub(super) exhausted: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ClaudeTurnAncestorKind {
    Input,
    Assistant,
    Link,
}

pub(super) struct ClaudeTurnAncestor {
    pub(super) at_ms: u64,
    pub(super) message_id: Option<String>,
    pub(super) kind: ClaudeTurnAncestorKind,
}

impl ClaudeTurnAncestry {
    pub(super) fn insert(
        &mut self,
        record: &ClaudeNativeTurnRecord,
        message_id: Option<&str>,
        kind: ClaudeTurnAncestorKind,
    ) {
        if self.nodes.contains_key(&record.record_id) {
            self.exhausted = true;
            return;
        }
        let parent_bytes = record
            .parent_record_id
            .as_deref()
            .filter(|p| !self.parents_with_children.contains(*p))
            .map_or(0, str::len);
        let msg_set_bytes = message_id
            .filter(|m| !self.seen_message_ids.contains(*m))
            .map_or(0, str::len);
        let bytes =
            record.record_id.len() + message_id.map_or(0, str::len) + parent_bytes + msg_set_bytes;
        if self.nodes.len() >= 4096 || bytes > 262_144usize.saturating_sub(self.bytes) {
            self.exhausted = true;
            return;
        }
        self.bytes += bytes;
        if let Some(parent_id) = record.parent_record_id.as_ref() {
            self.parents_with_children.insert(parent_id.clone());
        }
        if let Some(mid) = message_id {
            self.seen_message_ids.insert(mid.to_owned());
        }
        self.nodes.insert(
            record.record_id.clone(),
            ClaudeTurnAncestor {
                at_ms: record.at_ms,
                message_id: message_id.map(str::to_owned),
                kind,
            },
        );
    }

    pub(super) fn observe_pre_hook_record(&mut self, record: &ClaudeNativeTurnRecord) {
        match &record.kind {
            ClaudeNativeTurnRecordKind::Input { prompt_id } => {
                if self.prompt_id.as_deref() != Some(prompt_id.as_str()) {
                    *self = ClaudeTurnAncestry {
                        prompt_id: Some(prompt_id.clone()),
                        ..Default::default()
                    };
                } else if !self.nodes.contains_key(&record.record_id) {
                    // Two distinct native roots for one pending prompt ID are ambiguous.
                    self.exhausted = true;
                }
                self.insert(record, None, ClaudeTurnAncestorKind::Input);
            }
            ClaudeNativeTurnRecordKind::Assistant { message_id } => {
                if self.exhausted || self.prompt_id.is_none() {
                    return;
                }
                if self.nodes.contains_key(&record.record_id) {
                    self.exhausted = true;
                    return;
                }
                let has_parent = record
                    .parent_record_id
                    .as_ref()
                    .is_some_and(|parent| self.nodes.contains_key(parent));
                if has_parent {
                    self.insert(record, Some(message_id), ClaudeTurnAncestorKind::Assistant);
                }
            }
            ClaudeNativeTurnRecordKind::Link => {
                if self.exhausted || self.prompt_id.is_none() {
                    return;
                }
                if self.nodes.contains_key(&record.record_id) {
                    self.exhausted = true;
                    return;
                }
                let inherited = record
                    .parent_record_id
                    .as_ref()
                    .and_then(|parent| self.nodes.get(parent))
                    .map(|parent| parent.message_id.clone());
                if let Some(inherited) = inherited {
                    self.insert(record, inherited.as_deref(), ClaudeTurnAncestorKind::Link);
                }
            }
            ClaudeNativeTurnRecordKind::Interrupted { .. } => {}
        }
    }
}

pub(super) struct TurnAncestryView<'a> {
    pub(super) valid_owner: bool,
    pub(super) resume_seed_unconfirmed: bool,
    pub(super) native_session: Option<&'a str>,
    pub(super) open: &'a mut Option<ClaudeHookRecord>,
    pub(super) open_turn_origin: Option<nexus_contracts::TurnOrigin>,
    pub(super) unknown: &'a mut bool,
    pub(super) ambiguous: &'a mut bool,
    pub(super) revision: &'a mut u64,
    pub(super) transcript_turn: &'a mut ClaudeTurnAncestry,
    pub(super) pending_transcript_turn: &'a mut ClaudeTurnAncestry,
    pub(super) transcript_input_at_ms: &'a mut Option<u64>,
    pub(super) transcript_input_seq: &'a mut u64,
}

/// Called only after exact-source continuity has been checked. Native text never creates a
/// terminal boundary; only a structured harness record matching current hook+message ancestry can.
pub(super) fn observe_native_turn_records(
    view: TurnAncestryView<'_>,
    records: &[(ClaudeNativeTurnRecord, u64)],
    terminal_tail_complete: bool,
    observation_owner: uuid::Uuid,
) -> Vec<ClaudeHookRecord> {
    let mut ended = Vec::new();
    for (record, _) in records {
        if !view.valid_owner
            || view.resume_seed_unconfirmed
            || view.native_session != Some(record.native_session_id.as_str())
        {
            continue;
        }
        if matches!(record.kind, ClaudeNativeTurnRecordKind::Input { .. }) {
            if view
                .transcript_input_at_ms
                .is_some_and(|at| record.at_ms < at)
            {
                continue;
            }
            *view.transcript_input_at_ms = Some(record.at_ms);
            *view.transcript_input_seq = view.transcript_input_seq.saturating_add(1);
        }
        let Some(open) = view.open.as_ref() else {
            if matches!(record.kind, ClaudeNativeTurnRecordKind::Input { .. }) {
                // A new native input can precede its submit hook by ~20-30 ms. Keep the
                // projection unknown until the hook lands, and preserve the root in
                // `pending_transcript_turn` so it is not lost when the hook arrives (T-1781).
                *view.unknown = true;
                *view.revision = view.revision.saturating_add(1);
            }
            view.pending_transcript_turn.observe_pre_hook_record(record);
            continue;
        };
        // A self-started turn opened by a main-agent tool hook with no UserPromptSubmit has no
        // prompt-root ancestry. When interrupted during tool use, Claude writes a structured user
        // interruption row (`[Request interrupted by user for tool use]`) with no `Stop` hook.
        // Self-started `<task-notification>` turns that did fire `UserPromptSubmit` carry a real
        // `prompt_id` and recorded `Input` root row, so they use strict ancestry verification below.
        if view.open_turn_origin == Some(nexus_contracts::TurnOrigin::ByItself)
            && open.kind.as_deref() != Some("UserPromptSubmit")
        {
            if matches!(record.kind, ClaudeNativeTurnRecordKind::Interrupted { .. })
                && terminal_tail_complete
                && open.hook_at_ms.is_some_and(|at| record.at_ms >= at)
            {
                ended.push(open.clone());
                *view.open = None;
                *view.unknown = false;
                *view.ambiguous = false;
                *view.transcript_turn = ClaudeTurnAncestry::default();
                *view.revision = view.revision.saturating_add(1);
                tracing::info!(
                    target: "nexus::stop_timing",
                    phase = "stop.claude_native_interruption_self_started",
                    at_ms = nexus_common::now(),
                    native_at_ms = record.at_ms,
                    observation_owner = %observation_owner,
                    observation_revision = *view.revision,
                    "matched structured native interruption ended self-started foreground turn"
                );
            } else {
                view.pending_transcript_turn.observe_pre_hook_record(record);
            }
            continue;
        }
        let Some(prompt_id) = open.prompt_id.as_deref() else {
            view.pending_transcript_turn.observe_pre_hook_record(record);
            continue;
        };
        match &record.kind {
            ClaudeNativeTurnRecordKind::Input {
                prompt_id: input_prompt,
            } => {
                if input_prompt != prompt_id {
                    // The native input is ahead of hook ingestion. Drop old ancestry rather
                    // than letting its later interruption close work accepted for a new prompt,
                    // and buffer the new prompt's root for promotion when its hook arrives.
                    *view.transcript_turn = ClaudeTurnAncestry {
                        exhausted: view.transcript_turn.exhausted,
                        ..Default::default()
                    };
                    view.pending_transcript_turn.observe_pre_hook_record(record);
                    *view.unknown = true;
                    continue;
                }
                if view.transcript_turn.prompt_id.as_deref() != Some(prompt_id) {
                    *view.transcript_turn = ClaudeTurnAncestry {
                        prompt_id: Some(prompt_id.to_owned()),
                        exhausted: view.transcript_turn.exhausted,
                        ..Default::default()
                    };
                } else if !view.transcript_turn.nodes.contains_key(&record.record_id) {
                    // Two distinct native roots for one prompt ID are ambiguous, not a reset.
                    view.transcript_turn.exhausted = true;
                }
                view.transcript_turn
                    .insert(record, None, ClaudeTurnAncestorKind::Input);
            }
            ClaudeNativeTurnRecordKind::Assistant { .. }
            | ClaudeNativeTurnRecordKind::Link
            | ClaudeNativeTurnRecordKind::Interrupted { .. } => {
                let ancestry = &mut *view.transcript_turn;
                let parent_in_current = !ancestry.exhausted
                    && ancestry.prompt_id.as_deref() == Some(prompt_id)
                    && record
                        .parent_record_id
                        .as_ref()
                        .is_some_and(|parent| ancestry.nodes.contains_key(parent));
                if !parent_in_current {
                    view.pending_transcript_turn.observe_pre_hook_record(record);
                    continue;
                }
                if ancestry.nodes.contains_key(&record.record_id) {
                    ancestry.exhausted = true;
                    continue;
                }
                let Some(parent_id) = record.parent_record_id.as_deref() else {
                    continue;
                };
                let Some(parent) = ancestry.nodes.get(parent_id) else {
                    continue;
                };
                match &record.kind {
                    ClaudeNativeTurnRecordKind::Interrupted {
                        prompt_id: interrupted_prompt,
                        message_id,
                    } => {
                        let message_matches = match parent.kind {
                            // Interrupting an already-flushed assistant row must name that
                            // exact assistant message_id.
                            ClaudeTurnAncestorKind::Assistant => {
                                parent.message_id.as_ref() == Some(message_id)
                            }
                            // Interrupting after a Link (e.g. tool_result) names either the
                            // preceding assistant message OR a fresh in-flight API message_id
                            // started after the tool_result before any assistant block flushed
                            // (T-1781).
                            ClaudeTurnAncestorKind::Link => {
                                parent.message_id.as_ref() == Some(message_id)
                                    || (!ancestry.seen_message_ids.contains(message_id)
                                        && !ancestry.parents_with_children.contains(parent_id))
                            }
                            // Interrupting on the first API call right after the user Input
                            // (before any assistant block flushed) carries a fresh unseen
                            // message_id and is directly parented to the childless Input root.
                            ClaudeTurnAncestorKind::Input => {
                                !ancestry.seen_message_ids.contains(message_id)
                                    && !ancestry.parents_with_children.contains(parent_id)
                            }
                        };
                        if terminal_tail_complete
                            && record.at_ms >= parent.at_ms
                            && interrupted_prompt.as_deref() == Some(prompt_id)
                            && message_matches
                            && open.hook_at_ms.is_some_and(|at| record.at_ms >= at)
                        {
                            ended.push(open.clone());
                            *view.open = None;
                            *view.unknown = false;
                            *view.ambiguous = false;
                            *view.transcript_turn = ClaudeTurnAncestry::default();
                            *view.revision = view.revision.saturating_add(1);
                            tracing::info!(target: "nexus::stop_timing",
                                phase="stop.claude_native_interruption", at_ms=nexus_common::now(),
                                native_at_ms=record.at_ms, observation_owner=%observation_owner,
                                observation_revision=*view.revision,
                                "matched structured native interruption ended current foreground turn");
                        }
                    }
                    ClaudeNativeTurnRecordKind::Assistant { message_id } => {
                        ancestry.insert(record, Some(message_id), ClaudeTurnAncestorKind::Assistant)
                    }
                    ClaudeNativeTurnRecordKind::Link => {
                        // Preserve the nearest Assistant ancestor's message_id through intermediate
                        // Link records (`attachment`, `tool_result`, `system`, `isMeta`) so tool-use
                        // interruptions parented to a `tool_result` still match their exact
                        // assistant message without weakening wrong-message or pre-assistant checks.
                        let inherited = parent.message_id.clone();
                        ancestry.insert(record, inherited.as_deref(), ClaudeTurnAncestorKind::Link)
                    }
                    _ => {}
                }
            }
        }
    }
    ended
}

pub(super) enum ModelSourceState {
    Legacy,
    Pending,
    Ready,
    Unavailable(String),
}

pub(crate) enum ClaudeModelSource {
    Ready(CapturedClaudeResponseSource),
    Pending {
        hook_path: PathBuf,
        after_offset: u64,
        root: Option<String>,
        stored: Option<(String, PathBuf)>,
        allow_resume_rotation: bool,
    },
}

pub(super) struct ClaudeModelReporter {
    pub(super) reporting: nexus_agent::adapter::NativeModelReporting,
    pub(super) source: Option<ClaudeTranscriptCheckpoint>,
    pub(super) pending: Option<ClaudeModelSource>,
    pub(super) offset: u64,
    pub(super) messages: HashSet<String>,
    pub(super) message_bytes: usize,
    pub(super) usage_messages: HashSet<String>,
    pub(super) usage_message_bytes: usize,
    pub(super) last_statusline: Option<(i64, Value)>,
}

impl Drop for ClaudeModelReporter {
    fn drop(&mut self) {
        self.reporting.sink().revoke();
    }
}

impl ClaudeTurnCompletion {
    pub(crate) fn set_probe_context(&self, ctx: ClaudeProbeContext) {
        *self.probe_context.lock().unwrap() = ctx;
    }

    pub(crate) fn probe_context_snapshot(&self) -> ClaudeProbeContext {
        self.probe_context.lock().unwrap().clone()
    }

    pub(crate) fn set_model_state_publisher(&self, publisher: Arc<dyn Fn(Value) + Send + Sync>) {
        *self.model_state_publisher.lock().unwrap() = Some(publisher);
        *self.last_published_model_state.lock().unwrap() = None;
    }

    pub(crate) fn build_acp_state(&self, catalog: Option<&ModelCatalog>) -> Value {
        let (revision, native_session, switch, statusline_active, confirmed_choice) =
            self.switch_state_with_active();
        let catalog = catalog.filter(|_| native_session.is_some());
        let available = native_session.is_some() && catalog.is_some();
        let methods: BTreeSet<&'static str> = if available {
            [nexus_contracts::headed_models::QUEUE_MODEL_SWITCH]
                .into_iter()
                .collect()
        } else {
            BTreeSet::new()
        };
        let reason = if native_session.is_none() {
            Some("awaiting_native_session")
        } else if catalog.is_none() {
            Some("native_model_catalog_unavailable")
        } else {
            None
        };
        let reported_active = statusline_active.and_then(|active| {
            if native_session.as_deref() != Some(active.native_session_id.as_str()) {
                return None;
            }
            let choice_id = catalog.and_then(|cat| {
                cat.resolve_choice_id(&active.model_id, confirmed_choice.as_deref())
            });
            let mut reported = serde_json::json!({
                "kind": "configured",
                "modelId": active.model_id,
                "source": nexus_harness_claude::native::statusline::SOURCE,
                "observedAt": active.observed_at,
                "nativeSessionId": active.native_session_id,
            });
            if let Some(effort) = active.effort {
                reported["effort"] = serde_json::json!(effort);
            }
            if let Some(choice_id) = choice_id {
                reported["choiceId"] = serde_json::json!(choice_id);
            }
            Some(reported)
        });
        let harness_version = self.launch_claude_version.lock().unwrap().clone();
        let harness_version_checked = harness_version
            .as_deref()
            .map(nexus_harness_claude::native::catalog_cache::is_checked_claude_version);
        let harness_version_warning = match (harness_version.as_deref(), harness_version_checked) {
            (Some(ver), Some(false)) => Some(format!(
                "Claude version {ver} has not been checked against this adapter"
            )),
            _ => None,
        };
        serde_json::json!({
            "backend": "headed",
            "revision": revision,
            "initialize": null,
            "session": null,
            "methods": methods,
            "reason": reason,
            "modelCatalog": catalog.map(|c| c.json()),
            "modelSwitch": switch,
            "nativeSessionId": native_session,
            "reportedActive": reported_active,
            "harnessVersion": harness_version,
            "harnessVersionChecked": harness_version_checked,
            "harnessVersionWarning": harness_version_warning,
        })
    }

    /// Record the Claude binary version observed at session launch (idempotent) and notify
    /// state subscribers. No behavior hangs on whether the version is in the checked list.
    pub(crate) fn record_launch_claude_version(&self, version: String) {
        let trimmed = version.trim();
        if trimmed.is_empty() {
            return;
        }
        let updated = {
            let mut slot = self.launch_claude_version.lock().unwrap();
            if slot.is_none() {
                *slot = Some(trimmed.to_owned());
                true
            } else {
                false
            }
        };
        if updated {
            self.notify_model_state();
        }
    }

    pub(crate) fn notify_model_state(&self) {
        let Some(publisher) = self.model_state_publisher.lock().unwrap().clone() else {
            return;
        };
        let catalog = self.cached_catalog_snapshot.lock().unwrap().clone();
        let state = self.build_acp_state(catalog.as_ref());
        {
            let mut last = self.last_published_model_state.lock().unwrap();
            if last.as_ref() == Some(&state) {
                return;
            }
            *last = Some(state.clone());
        }
        publisher(state);
    }

    #[doc(hidden)]
    pub(crate) fn seed_model_catalog(&self, catalog: Option<ModelCatalog>) {
        {
            let mut cache = self
                .model_catalog
                .try_lock()
                .expect("seed_model_catalog must not race with an active catalog probe");
            match catalog.clone() {
                Some(catalog) => {
                    cache.cached = Some(catalog);
                    cache.consecutive_failures = 0;
                    cache.retry_not_before = None;
                }
                None => {
                    cache.cached = None;
                    cache.record_failure(Instant::now());
                }
            }
        }
        *self.cached_catalog_snapshot.lock().unwrap() = catalog;
        self.notify_model_state();
    }

    #[doc(hidden)]
    pub(crate) fn set_model_catalog_retry_backoff(&self, base: Duration, max: Duration) {
        let mut cache = self
            .model_catalog
            .try_lock()
            .expect("set_model_catalog_retry_backoff must not race with an active catalog probe");
        cache.retry_base = base;
        cache.retry_max = max;
    }

    pub(crate) fn set_shared_catalog_cache(
        &self,
        cache: Arc<nexus_harness_claude::native::catalog_cache::ClaudeCatalogCache>,
        account_key: String,
        launch_version: Option<String>,
    ) {
        *self.shared_catalog_cache.lock().unwrap() = Some(cache);
        *self.catalog_account_key.lock().unwrap() =
            nexus_harness_claude::native::catalog_cache::normalize_account_key(&account_key);
        if launch_version.is_some() {
            *self.launch_claude_version.lock().unwrap() = launch_version;
        }
    }

    pub(crate) fn clear_cached_model_catalog(&self) {
        if let Ok(mut cache) = self.model_catalog.try_lock() {
            cache.cached = None;
            cache.consecutive_failures = 0;
            cache.retry_not_before = None;
        }
        *self.cached_catalog_snapshot.lock().unwrap() = None;
    }

    /// Return the currently known model catalog without spawning or waiting on any CLI probe.
    /// Reads the per-binding snapshot first, then checks the daemon-wide shared cache in memory.
    pub(crate) fn cached_model_catalog(&self) -> Option<ModelCatalog> {
        if let Some(catalog) = self.cached_catalog_snapshot.lock().unwrap().clone() {
            return Some(catalog);
        }
        let shared = self.shared_catalog_cache.lock().unwrap().clone()?;
        let account_key = self.catalog_account_key.lock().unwrap().clone();
        let launch_ver = self.launch_claude_version.lock().unwrap().clone();
        let catalog = shared.get_for_launch_version(launch_ver.as_deref(), None, &account_key)?;
        *self.cached_catalog_snapshot.lock().unwrap() = Some(catalog.clone());
        if let Ok(mut cache) = self.model_catalog.try_lock() {
            if cache.cached.is_none() {
                cache.cached = Some(catalog.clone());
                cache.consecutive_failures = 0;
                cache.retry_not_before = None;
            }
        }
        Some(catalog)
    }

    /// Start background model catalog discovery if no catalog is cached yet and no probe is
    /// already running or cooling down in retry backoff. Never blocks the caller.
    pub(crate) fn trigger_background_model_catalog_discovery(self: &Arc<Self>) {
        if self.cached_catalog_snapshot.lock().unwrap().is_some() {
            return;
        }
        {
            let Ok(cache) = self.model_catalog.try_lock() else {
                return;
            };
            if cache.cached.is_some() {
                return;
            }
            if cache
                .retry_not_before
                .is_some_and(|not_before| Instant::now() < not_before)
            {
                return;
            }
        }
        if self
            .catalog_discovery_in_flight
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            self.catalog_discovery_in_flight
                .store(false, Ordering::Release);
            return;
        };
        let completion = Arc::clone(self);
        handle.spawn(async move {
            struct CatalogDiscoveryGuard(Arc<ClaudeTurnCompletion>);
            impl Drop for CatalogDiscoveryGuard {
                fn drop(&mut self) {
                    self.0
                        .catalog_discovery_in_flight
                        .store(false, Ordering::Release);
                }
            }
            let _guard = CatalogDiscoveryGuard(Arc::clone(&completion));
            let _ = completion.discover_model_catalog().await;
        });
    }

    pub(crate) async fn discover_model_catalog(&self) -> Option<ModelCatalog> {
        let mut cache = self.model_catalog.lock().await;
        if let Some(catalog) = cache.cached.as_ref() {
            return Some(catalog.clone());
        }
        let now = Instant::now();
        if cache
            .retry_not_before
            .is_some_and(|not_before| now < not_before)
        {
            return None;
        }
        let ctx = self.probe_context.lock().unwrap().clone();
        let shared = self.shared_catalog_cache.lock().unwrap().clone();
        let discovered = if let Some(shared) = shared {
            let account_key = self.catalog_account_key.lock().unwrap().clone();
            let launch_ver = self.launch_claude_version.lock().unwrap().clone();
            match shared
                .get_or_discover(&ctx, launch_ver.as_deref(), &account_key)
                .await
            {
                Some((ver, catalog)) => {
                    let mut launch_slot = self.launch_claude_version.lock().unwrap();
                    if launch_slot.is_none() {
                        *launch_slot = Some(ver);
                    }
                    Some(catalog)
                }
                None => None,
            }
        } else {
            nexus_harness_claude::native::model_catalog::discover(&ctx).await
        };
        match discovered {
            Some(catalog) => {
                cache.cached = Some(catalog.clone());
                cache.consecutive_failures = 0;
                cache.retry_not_before = None;
                drop(cache);
                *self.cached_catalog_snapshot.lock().unwrap() = Some(catalog.clone());
                self.notify_model_state();
                Some(catalog)
            }
            None => {
                cache.record_failure(Instant::now());
                None
            }
        }
    }
}

#[cfg(test)]
mod model_push_tests {
    use super::*;
    use nexus_harness_claude::native::model_catalog::{EffortAvailability, ModelOption};
    use std::sync::Mutex;

    #[test]
    fn model_state_publisher_pushes_on_catalog_seed_and_deduplicates_identical_snapshots() {
        let owner = ClaudeTurnCompletion::new(Some("native_1".into()), None);
        let published: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
        let sink = published.clone();
        owner.set_model_state_publisher(Arc::new(move |state| {
            sink.lock().unwrap().push(state);
        }));

        let catalog = ModelCatalog {
            options: vec![ModelOption {
                model_id: "opus".into(),
                name: "Opus".into(),
                description: None,
                resolved_model_id: None,
                alias: false,
                efforts: vec!["high".into()],
                effort_availability: EffortAvailability::Available,
            }],
            effort_availability: EffortAvailability::Available,
            effort_reason: None,
        };
        owner.seed_model_catalog(Some(catalog.clone()));
        // Re-seeding identical catalog must not push duplicate frame.
        owner.seed_model_catalog(Some(catalog));

        let frames = published.lock().unwrap();
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0]["nativeSessionId"], "native_1");
        assert_eq!(frames[0]["modelCatalog"]["source"], "claude.cli.initialize");
    }

    #[tokio::test]
    async fn shared_catalog_cache_serves_launch_version_without_probing_and_supports_clear() {
        let dir = tempfile::tempdir().unwrap();
        let cache = Arc::new(
            nexus_harness_claude::native::catalog_cache::ClaudeCatalogCache::load_or_new(
                nexus_harness_claude::native::catalog_cache::ClaudeCatalogCache::default_path(
                    dir.path(),
                ),
            ),
        );
        let cat_old = ModelCatalog {
            options: vec![ModelOption {
                model_id: "claude-opus-5-5".into(),
                name: "Opus 5.5".into(),
                description: None,
                resolved_model_id: Some("claude-opus-5-5".into()),
                alias: false,
                efforts: vec!["high".into()],
                effort_availability: EffortAvailability::Available,
            }],
            effort_availability: EffortAvailability::Available,
            effort_reason: None,
        };
        let cat_new = ModelCatalog {
            options: vec![ModelOption {
                model_id: "claude-opus-5-6".into(),
                name: "Opus 5.6".into(),
                description: None,
                resolved_model_id: Some("claude-opus-5-6".into()),
                alias: false,
                efforts: vec!["high".into()],
                effort_availability: EffortAvailability::Available,
            }],
            effort_availability: EffortAvailability::Available,
            effort_reason: None,
        };
        cache
            .put("2.1.354", "acc_ultra", Some("/bin/claude"), cat_old.clone())
            .unwrap();
        cache
            .put("2.1.355", "acc_ultra", Some("/bin/claude"), cat_new.clone())
            .unwrap();

        // Older session pinned to launch version 2.1.354 serves 2.1.354 from memory with 0 probes.
        let older_session = ClaudeTurnCompletion::new(Some("native_old".into()), None);
        older_session.set_shared_catalog_cache(
            cache.clone(),
            "acc_ultra".into(),
            Some("2.1.354".into()),
        );
        assert_eq!(older_session.discover_model_catalog().await, Some(cat_old));

        // Newer session launched on 2.1.355 serves 2.1.355 from memory with 0 probes.
        let newer_session = ClaudeTurnCompletion::new(Some("native_new".into()), None);
        newer_session.set_shared_catalog_cache(
            cache.clone(),
            "acc_ultra".into(),
            Some("2.1.355".into()),
        );
        assert_eq!(
            newer_session.discover_model_catalog().await,
            Some(cat_new.clone())
        );

        // Clearing per-session cache allows picking up an updated catalog entry on next read.
        let cat_refreshed = ModelCatalog {
            options: vec![ModelOption {
                model_id: "claude-sonnet-5-6".into(),
                name: "Sonnet 5.6".into(),
                description: None,
                resolved_model_id: Some("claude-sonnet-5-6".into()),
                alias: false,
                efforts: vec!["medium".into(), "high".into()],
                effort_availability: EffortAvailability::Available,
            }],
            effort_availability: EffortAvailability::Available,
            effort_reason: None,
        };
        cache
            .put(
                "2.1.355",
                "acc_ultra",
                Some("/bin/claude"),
                cat_refreshed.clone(),
            )
            .unwrap();
        newer_session.clear_cached_model_catalog();
        assert_eq!(
            newer_session.discover_model_catalog().await,
            Some(cat_refreshed)
        );
    }
}
