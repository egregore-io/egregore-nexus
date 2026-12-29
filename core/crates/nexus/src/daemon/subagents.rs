//! Thread-safe registry of live subagents and external worker processes per active runtime.

use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use nexus_contracts::{
    GatewayProjectionKind, RecentSubagentStatus, RecentSubagentSummary, RuntimeSubagentKind,
    RuntimeSubagentSummary,
};
use nexus_store::repos::AgentRuntimes;
use nexus_store::Store;
use serde_json::json;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::daemon::gateway_stream_socket::GatewayStreamPublisher;
use crate::daemon::proc_workers::scan_active_workers;

/// Default cadence for the shared daemon-wide `/proc` worker diff watcher. Exceeds the 500 ms
/// `scan_active_workers` TTL so each tick performs one fresh `spawn_blocking` scan while immediate
/// Gateway re-reads triggered by `RuntimeSubagentsChanged` reuse that warm cache entry.
pub const DEFAULT_PROC_WORKER_WATCH_INTERVAL: Duration = Duration::from_millis(1_000);

/// Maximum number of recently finished subagents retained in memory across all runtimes (T-1523).
pub const MAX_RECENT_SUBAGENTS: usize = 200;

#[derive(Debug, Clone, PartialEq, Eq)]
struct TrackedEntry {
    source: Option<String>,
    summary: RuntimeSubagentSummary,
}

#[derive(Debug, Default, Clone)]
struct RuntimeSubagentBucket {
    agent_id: Option<String>,
    items: HashMap<String, TrackedEntry>,
}

impl RuntimeSubagentBucket {
    fn sorted_summaries(&self) -> Vec<RuntimeSubagentSummary> {
        let mut out: Vec<RuntimeSubagentSummary> =
            self.items.values().map(|e| e.summary.clone()).collect();
        sort_and_dedupe(&mut out);
        out
    }
}

/// Unified per-harness subagent accounting sink.
///
/// Each harness translates its own native lifecycle signals (hooks, app-server notifications,
/// plugin child streams) into live subagent updates through this interface — never via shared
/// terminal screen parsing.
pub trait SubagentSourceSink: Send + Sync {
    fn source_id(&self) -> &'static str;
    fn kind(&self) -> RuntimeSubagentKind;
    fn upsert_live(&self, runtime_id: &str, agent_id: Option<&str>, entry: RuntimeSubagentSummary);
    fn remove_live(&self, runtime_id: &str, subagent_id: &str) -> bool;
    fn reconcile_live(
        &self,
        runtime_id: &str,
        agent_id: Option<&str>,
        entries: Vec<RuntimeSubagentSummary>,
    );
    fn clear_all(&self, runtime_id: &str);
}

/// Concrete per-harness sink scoped to one `(source, RuntimeSubagentKind)` namespace inside
/// [`RuntimeSubagentRegistry`].
#[derive(Clone)]
pub struct HarnessSubagentSink {
    registry: Arc<RuntimeSubagentRegistry>,
    source: &'static str,
    kind: RuntimeSubagentKind,
}

impl HarnessSubagentSink {
    pub fn claude(registry: Arc<RuntimeSubagentRegistry>) -> Self {
        Self {
            registry,
            source: "claude_hook",
            kind: RuntimeSubagentKind::ClaudeSubagent,
        }
    }

    pub fn antigravity(registry: Arc<RuntimeSubagentRegistry>) -> Self {
        Self {
            registry,
            source: "agy_hook",
            kind: RuntimeSubagentKind::AgySubagent,
        }
    }

    pub fn codex(registry: Arc<RuntimeSubagentRegistry>) -> Self {
        Self {
            registry,
            source: "codex_appserver",
            kind: RuntimeSubagentKind::CodexThread,
        }
    }

    pub fn opencode(registry: Arc<RuntimeSubagentRegistry>) -> Self {
        Self {
            registry,
            source: "opencode_plugin",
            kind: RuntimeSubagentKind::OpenCodeSubagent,
        }
    }

    pub fn background_process(
        registry: Arc<RuntimeSubagentRegistry>,
        source: &'static str,
    ) -> Self {
        Self {
            registry,
            source,
            kind: RuntimeSubagentKind::BackgroundProcess,
        }
    }

    pub fn registry(&self) -> &Arc<RuntimeSubagentRegistry> {
        &self.registry
    }
}

impl SubagentSourceSink for HarnessSubagentSink {
    fn source_id(&self) -> &'static str {
        self.source
    }

    fn kind(&self) -> RuntimeSubagentKind {
        self.kind
    }

    fn upsert_live(
        &self,
        runtime_id: &str,
        agent_id: Option<&str>,
        mut entry: RuntimeSubagentSummary,
    ) {
        entry.kind = self.kind;
        self.registry
            .upsert_with_source(runtime_id, agent_id, self.source, entry);
    }

    fn remove_live(&self, runtime_id: &str, subagent_id: &str) -> bool {
        self.registry.remove(runtime_id, subagent_id)
    }

    fn reconcile_live(
        &self,
        runtime_id: &str,
        agent_id: Option<&str>,
        mut entries: Vec<RuntimeSubagentSummary>,
    ) {
        for entry in &mut entries {
            entry.kind = self.kind;
        }
        self.registry
            .replace_source(runtime_id, agent_id, self.source, entries);
    }

    fn clear_all(&self, runtime_id: &str) {
        self.registry.clear_source(runtime_id, self.source);
        self.registry.clear_kind(runtime_id, self.kind);
    }
}

/// Thread-safe per-runtime registry of live tracked subagents, merged with `/proc` worker scans
/// on snapshot reads and emitting `runtime.subagents.changed` Gateway projection wakeups when
/// tracked subagents or scanned `/proc` workers change.
#[derive(Default)]
pub struct RuntimeSubagentRegistry {
    buckets: Mutex<HashMap<String, RuntimeSubagentBucket>>,
    /// Last scanned `/proc` worker snapshot per active `runtime_id`, storing `(agent_id, workers)`
    /// so the shared daemon watcher can diff appearances, exits, and runtime teardown/rebinds.
    last_scanned: Mutex<HashMap<String, (String, Vec<RuntimeSubagentSummary>)>>,
    /// Bounded newest-first ring buffer of recently finished subagents (T-1523).
    recent: Mutex<VecDeque<RecentSubagentSummary>>,
    gateway_stream: Mutex<Option<GatewayStreamPublisher>>,
    /// Optional callback fired whenever tracked or scanned live entries change for a runtime,
    /// carrying `(runtime_id, has_live_work)` so daemon presence stays aligned with background
    /// work transitions (T-1184).
    live_change_hook: Mutex<Option<Arc<dyn Fn(String, bool) + Send + Sync>>>,
    /// Optional shared activity-based liveness tracker fed by hook forwarders (T-1147).
    activity_liveness:
        Mutex<Option<Arc<crate::daemon::activity_liveness::ActivityLivenessTracker>>>,
}

impl RuntimeSubagentRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_gateway_stream(gateway_stream: Option<GatewayStreamPublisher>) -> Self {
        Self {
            buckets: Mutex::new(HashMap::new()),
            last_scanned: Mutex::new(HashMap::new()),
            recent: Mutex::new(VecDeque::new()),
            gateway_stream: Mutex::new(gateway_stream),
            live_change_hook: Mutex::new(None),
            activity_liveness: Mutex::new(None),
        }
    }

    /// Attach the shared activity-based liveness tracker so hook forwarders can report
    /// `PreToolUse` / `PostToolUse` / hook activity directly (T-1147).
    pub fn attach_activity_liveness(
        &self,
        tracker: Arc<crate::daemon::activity_liveness::ActivityLivenessTracker>,
    ) {
        *self.activity_liveness.lock().unwrap() = Some(tracker);
    }

    /// Record a hook lifecycle event (`PreToolUse`, `PostToolUse`, `PostToolUseFailure`, etc.)
    /// into the attached `ActivityLivenessTracker` (T-1147).
    pub fn record_hook_event(
        &self,
        runtime_id: &str,
        hook_event: &str,
        tool_call_id: Option<&str>,
    ) {
        if let Some(tracker) = self.activity_liveness.lock().unwrap().clone() {
            tracker.record_hook_event(runtime_id, hook_event, tool_call_id, nexus_common::now());
        }
    }

    /// Register a callback invoked whenever a runtime's live background-work set changes (T-1184).
    pub fn set_live_change_hook<F>(&self, hook: F)
    where
        F: Fn(String, bool) + Send + Sync + 'static,
    {
        *self.live_change_hook.lock().unwrap() = Some(Arc::new(hook));
    }

    /// True if `runtime_id` currently has any live tracked subagent, background process/task,
    /// or last-scanned `/proc` worker (non-blocking in-memory check) (T-1184).
    pub fn has_live_for_runtime(&self, runtime_id: &str) -> bool {
        let has_tracked = self
            .buckets
            .lock()
            .unwrap()
            .get(runtime_id)
            .is_some_and(|bucket| bucket.items.values().any(|e| e.summary.live));
        if has_tracked {
            return true;
        }
        self.last_scanned
            .lock()
            .unwrap()
            .get(runtime_id)
            .is_some_and(|(_, workers)| workers.iter().any(|w| w.live))
    }

    fn notify_live_change(&self, runtime_id: &str) {
        let hook = self.live_change_hook.lock().unwrap().clone();
        if let Some(hook) = hook {
            hook(
                runtime_id.to_string(),
                self.has_live_for_runtime(runtime_id),
            );
        }
    }

    pub fn attach_gateway_stream(&self, gateway_stream: GatewayStreamPublisher) {
        *self.gateway_stream.lock().unwrap() = Some(gateway_stream);
    }

    /// Number of runtime buckets currently retained in memory (for daemon memory diagnostics).
    pub fn bucket_count(&self) -> usize {
        self.buckets.lock().unwrap().len()
    }

    /// Record the durable `agent_id` for `runtime_id` so subsequent changes can notify Gateway.
    pub fn bind_agent(&self, runtime_id: &str, agent_id: &str) {
        if agent_id.trim().is_empty() {
            return;
        }
        let mut buckets = self.buckets.lock().unwrap();
        let bucket = buckets.entry(runtime_id.to_string()).or_default();
        if bucket.agent_id.is_none() {
            bucket.agent_id = Some(agent_id.to_string());
        }
    }

    /// Insert or update a tracked live subagent for `runtime_id`.
    pub fn upsert(&self, runtime_id: &str, agent_id: Option<&str>, entry: RuntimeSubagentSummary) {
        self.upsert_inner(runtime_id, agent_id, None, entry);
    }

    /// Insert or update a tracked live subagent attributed to an explicit observer `source`
    /// (allowing [`Self::replace_source`] to reconcile only that source's entries).
    pub fn upsert_with_source(
        &self,
        runtime_id: &str,
        agent_id: Option<&str>,
        source: &str,
        entry: RuntimeSubagentSummary,
    ) {
        self.upsert_inner(runtime_id, agent_id, Some(source), entry);
    }

    fn upsert_inner(
        &self,
        runtime_id: &str,
        agent_id: Option<&str>,
        source: Option<&str>,
        mut entry: RuntimeSubagentSummary,
    ) {
        let changed = {
            let mut buckets = self.buckets.lock().unwrap();
            let bucket = buckets.entry(runtime_id.to_string()).or_default();
            if let Some(aid) = agent_id.filter(|id| !id.trim().is_empty()) {
                bucket.agent_id = Some(aid.to_string());
            }
            let before = bucket.sorted_summaries();

            if let Some(existing) = bucket.items.get(&entry.id) {
                if existing.summary.started_at > 0
                    && (entry.started_at <= 0 || entry.started_at > existing.summary.started_at)
                {
                    entry.started_at = existing.summary.started_at;
                }
                if (entry.who.trim().is_empty() || entry.who == "subagent")
                    && !existing.summary.who.trim().is_empty()
                    && existing.summary.who != "subagent"
                {
                    entry.who = existing.summary.who.clone();
                }
                if entry.task.is_none() {
                    entry.task = existing.summary.task.clone();
                }
                if entry.model.is_none() {
                    entry.model = existing.summary.model.clone();
                }
            }

            bucket.items.insert(
                entry.id.clone(),
                TrackedEntry {
                    source: source.map(str::to_string),
                    summary: entry,
                },
            );
            let after = bucket.sorted_summaries();
            (
                before != after,
                (before != after).then(|| bucket.agent_id.clone()).flatten(),
            )
        };

        if changed.0 {
            self.notify_live_change(runtime_id);
        }
        if let Some(aid) = changed.1 {
            self.publish_changed(runtime_id, &aid);
        }
    }

    /// Remove one tracked subagent by `subagent_id` from `runtime_id`.
    pub fn remove(&self, runtime_id: &str, subagent_id: &str) -> bool {
        let (removed_entry, notify_agent) = {
            let mut buckets = self.buckets.lock().unwrap();
            let Some(bucket) = buckets.get_mut(runtime_id) else {
                return false;
            };
            let removed = bucket.items.remove(subagent_id);
            let agent_id = if removed.is_some() {
                bucket.agent_id.clone()
            } else {
                None
            };
            (removed, agent_id)
        };
        if let Some(entry) = removed_entry {
            self.record_finished(
                runtime_id,
                notify_agent.as_deref(),
                entry.summary,
                RecentSubagentStatus::Completed,
            );
            self.notify_live_change(runtime_id);
            if let Some(aid) = notify_agent {
                self.publish_changed(runtime_id, &aid);
            }
            return true;
        }
        false
    }

    /// Enrich `task` / `model` on an existing tracked entry without resurrecting it if removed.
    pub fn update_metadata_if_present(
        &self,
        runtime_id: &str,
        subagent_id: &str,
        task: Option<String>,
        model: Option<String>,
    ) {
        if task.is_none() && model.is_none() {
            return;
        }
        let notify_agent = {
            let mut buckets = self.buckets.lock().unwrap();
            let Some(bucket) = buckets.get_mut(runtime_id) else {
                return;
            };
            let before = bucket.sorted_summaries();
            let Some(entry) = bucket.items.get_mut(subagent_id) else {
                return;
            };
            if entry.summary.task.is_none() {
                entry.summary.task = task;
            }
            if entry.summary.model.is_none() {
                entry.summary.model = model;
            }
            let after = bucket.sorted_summaries();
            (before != after).then(|| bucket.agent_id.clone()).flatten()
        };
        if let Some(aid) = notify_agent {
            self.publish_changed(runtime_id, &aid);
        }
    }

    /// Atomically replace every tracked entry for `(runtime_id, source)` with `entries`,
    /// preserving earlier `started_at` and already-known `who`/`task`/`model` metadata on
    /// surviving entry IDs when the replacement leaves them generic or unset.
    pub fn replace_source(
        &self,
        runtime_id: &str,
        agent_id: Option<&str>,
        source: &str,
        entries: Vec<RuntimeSubagentSummary>,
    ) {
        let (did_change, notify_agent, finished_entries, bucket_agent_id) = {
            let mut buckets = self.buckets.lock().unwrap();
            let bucket = buckets.entry(runtime_id.to_string()).or_default();
            if let Some(aid) = agent_id.filter(|id| !id.trim().is_empty()) {
                bucket.agent_id = Some(aid.to_string());
            }
            let before = bucket.sorted_summaries();
            let mut preserved: HashMap<String, RuntimeSubagentSummary> = HashMap::new();
            bucket.items.retain(|id, item| {
                if item.source.as_deref() == Some(source) {
                    preserved.insert(id.clone(), item.summary.clone());
                    false
                } else {
                    true
                }
            });
            let mut surviving_ids = HashSet::with_capacity(entries.len());
            for mut entry in entries {
                surviving_ids.insert(entry.id.clone());
                if let Some(prev) = preserved.get(&entry.id) {
                    if prev.started_at > 0
                        && (entry.started_at <= 0 || entry.started_at > prev.started_at)
                    {
                        entry.started_at = prev.started_at;
                    }
                    if (entry.who.trim().is_empty() || entry.who == "subagent")
                        && !prev.who.trim().is_empty()
                        && prev.who != "subagent"
                    {
                        entry.who = prev.who.clone();
                    }
                    if entry.task.is_none() {
                        entry.task = prev.task.clone();
                    }
                    if entry.model.is_none() {
                        entry.model = prev.model.clone();
                    }
                }
                bucket.items.insert(
                    entry.id.clone(),
                    TrackedEntry {
                        source: Some(source.to_string()),
                        summary: entry,
                    },
                );
            }
            let finished: Vec<RuntimeSubagentSummary> = preserved
                .into_iter()
                .filter(|(id, _)| !surviving_ids.contains(id))
                .map(|(_, summary)| summary)
                .collect();
            let after = bucket.sorted_summaries();
            let changed = before != after;
            (
                changed,
                changed.then(|| bucket.agent_id.clone()).flatten(),
                finished,
                bucket.agent_id.clone(),
            )
        };

        for summary in finished_entries {
            self.record_finished(
                runtime_id,
                bucket_agent_id.as_deref(),
                summary,
                RecentSubagentStatus::Completed,
            );
        }
        if did_change {
            self.notify_live_change(runtime_id);
        }
        if let Some(aid) = notify_agent {
            self.publish_changed(runtime_id, &aid);
        }
    }

    /// Clear all tracked entries and last-scanned worker state for `runtime_id`.
    pub fn clear_runtime(&self, runtime_id: &str) {
        let (tracked_notify, tracked_finished) = {
            let mut buckets = self.buckets.lock().unwrap();
            match buckets.remove(runtime_id) {
                Some(bucket) if !bucket.items.is_empty() => {
                    let items: Vec<RuntimeSubagentSummary> =
                        bucket.items.into_values().map(|e| e.summary).collect();
                    (bucket.agent_id, items)
                }
                _ => (None, Vec::new()),
            }
        };
        let (scanned_notify, scanned_finished) = {
            let mut last_scanned = self.last_scanned.lock().unwrap();
            match last_scanned.remove(runtime_id) {
                Some((agent_id, items)) if !items.is_empty() => {
                    let notify = (!agent_id.trim().is_empty()).then_some(agent_id);
                    (notify, items)
                }
                _ => (None, Vec::new()),
            }
        };
        let agent_for_recent = tracked_notify.as_deref().or(scanned_notify.as_deref());
        let had_any = !tracked_finished.is_empty() || !scanned_finished.is_empty();
        for summary in tracked_finished.into_iter().chain(scanned_finished) {
            self.record_finished(
                runtime_id,
                agent_for_recent,
                summary,
                RecentSubagentStatus::Stopped,
            );
        }
        if had_any {
            self.notify_live_change(runtime_id);
        }
        if let Some(aid) = tracked_notify.or(scanned_notify) {
            self.publish_changed(runtime_id, &aid);
        }
    }

    /// Clear all tracked entries of `kind` for `runtime_id`.
    pub fn clear_kind(&self, runtime_id: &str, kind: RuntimeSubagentKind) {
        let (notify_agent, finished) = {
            let mut buckets = self.buckets.lock().unwrap();
            let Some(bucket) = buckets.get_mut(runtime_id) else {
                return;
            };
            let mut removed = Vec::new();
            bucket.items.retain(|_, item| {
                if item.summary.kind == kind {
                    removed.push(item.summary.clone());
                    false
                } else {
                    true
                }
            });
            let aid = if !removed.is_empty() {
                bucket.agent_id.clone()
            } else {
                None
            };
            (aid, removed)
        };
        let had_removed = !finished.is_empty();
        for summary in finished {
            self.record_finished(
                runtime_id,
                notify_agent.as_deref(),
                summary,
                RecentSubagentStatus::Completed,
            );
        }
        if had_removed {
            self.notify_live_change(runtime_id);
        }
        if let Some(aid) = notify_agent {
            self.publish_changed(runtime_id, &aid);
        }
    }

    /// Clear all tracked entries belonging to `source` for `runtime_id`.
    pub fn clear_source(&self, runtime_id: &str, source: &str) {
        let (notify_agent, finished) = {
            let mut buckets = self.buckets.lock().unwrap();
            let Some(bucket) = buckets.get_mut(runtime_id) else {
                return;
            };
            let mut removed = Vec::new();
            bucket.items.retain(|_, item| {
                if item.source.as_deref() == Some(source) {
                    removed.push(item.summary.clone());
                    false
                } else {
                    true
                }
            });
            let aid = if !removed.is_empty() {
                bucket.agent_id.clone()
            } else {
                None
            };
            (aid, removed)
        };
        let had_removed = !finished.is_empty();
        for summary in finished {
            self.record_finished(
                runtime_id,
                notify_agent.as_deref(),
                summary,
                RecentSubagentStatus::Completed,
            );
        }
        if had_removed {
            self.notify_live_change(runtime_id);
        }
        if let Some(aid) = notify_agent {
            self.publish_changed(runtime_id, &aid);
        }
    }

    /// Merge tracked subagents with live `/proc` worker scans across all active `runtime_roots`.
    pub fn snapshot_all(
        &self,
        runtime_roots: &[(String, u32)],
    ) -> HashMap<String, Vec<RuntimeSubagentSummary>> {
        let scanned = scan_active_workers(runtime_roots);
        let tracked = {
            let buckets = self.buckets.lock().unwrap();
            buckets
                .iter()
                .map(|(rt, bucket)| (rt.clone(), bucket.sorted_summaries()))
                .collect::<HashMap<_, _>>()
        };

        let mut all_runtimes: HashSet<String> = tracked.keys().cloned().collect();
        all_runtimes.extend(scanned.keys().cloned());

        let mut out = HashMap::new();
        for runtime_id in all_runtimes {
            let mut combined = tracked.get(&runtime_id).cloned().unwrap_or_default();
            if let Some(workers) = scanned.get(&runtime_id) {
                combined.extend(workers.iter().cloned());
            }
            sort_and_dedupe(&mut combined);
            if !combined.is_empty() {
                out.insert(runtime_id, combined);
            }
        }
        out
    }

    /// Return merged live subagents for a single `runtime_id` given the active `runtime_roots`.
    pub fn snapshot_for_runtime(
        &self,
        runtime_id: &str,
        runtime_roots: &[(String, u32)],
    ) -> Vec<RuntimeSubagentSummary> {
        let scanned = if runtime_roots.iter().any(|(id, _)| id == runtime_id) {
            scan_active_workers(runtime_roots)
                .remove(runtime_id)
                .unwrap_or_default()
        } else {
            Vec::new()
        };
        let mut combined = {
            let buckets = self.buckets.lock().unwrap();
            buckets
                .get(runtime_id)
                .map(RuntimeSubagentBucket::sorted_summaries)
                .unwrap_or_default()
        };
        combined.extend(scanned);
        sort_and_dedupe(&mut combined);
        combined
    }

    /// Diff a fresh `/proc` worker scan against the last observed scanned set for each active
    /// runtime, emitting `runtime.subagents.changed` projection wakeups whenever workers appear,
    /// change, disappear, or belong to a runtime that has stopped/rebound out of `active_owners`.
    ///
    /// Returns the sorted list of `(runtime_id, agent_id)` pairs that changed.
    pub fn reconcile_scanned_workers(
        &self,
        active_owners: &[(String, String, u32)],
        mut scanned: HashMap<String, Vec<RuntimeSubagentSummary>>,
    ) -> Vec<(String, String)> {
        let mut active_agent_by_runtime: HashMap<&str, &str> =
            HashMap::with_capacity(active_owners.len());
        for (runtime_id, agent_id, pid) in active_owners {
            if *pid > 0 && !runtime_id.trim().is_empty() {
                active_agent_by_runtime.insert(runtime_id.as_str(), agent_id.as_str());
            }
        }

        let mut changed: Vec<(String, String)> = Vec::new();
        let mut finished: Vec<(
            String,
            Option<String>,
            RuntimeSubagentSummary,
            RecentSubagentStatus,
        )> = Vec::new();
        {
            let mut last_scanned = self.last_scanned.lock().unwrap();

            // 1. Any runtime that stopped or rebound out of `active_owners` drops its previously
            // observed workers and emits a wakeup if it had any live workers.
            let removed_runtimes: Vec<String> = last_scanned
                .keys()
                .filter(|rt| !active_agent_by_runtime.contains_key(rt.as_str()))
                .cloned()
                .collect();
            for rt in removed_runtimes {
                if let Some((prev_agent_id, prev_workers)) = last_scanned.remove(&rt) {
                    let aid = (!prev_agent_id.trim().is_empty()).then_some(prev_agent_id);
                    if !prev_workers.is_empty() {
                        for worker in prev_workers {
                            finished.push((
                                rt.clone(),
                                aid.clone(),
                                worker,
                                RecentSubagentStatus::Stopped,
                            ));
                        }
                        if let Some(aid_str) = aid {
                            changed.push((rt, aid_str));
                        }
                    }
                }
            }

            // 2. For every currently active runtime, compare normalized workers against the last
            // observed snapshot. Stopped/unlisted keys in `scanned` are ignored.
            for (&runtime_id, &agent_id) in &active_agent_by_runtime {
                let mut next_workers = scanned.remove(runtime_id).unwrap_or_default();
                sort_and_dedupe(&mut next_workers);

                let prev_workers = last_scanned
                    .get(runtime_id)
                    .map(|(_, workers)| workers.as_slice())
                    .unwrap_or(&[]);
                if prev_workers != next_workers.as_slice() {
                    let next_ids: HashSet<&str> =
                        next_workers.iter().map(|w| w.id.as_str()).collect();
                    let prev_agent = last_scanned.get(runtime_id).map(|(aid, _)| aid.clone());
                    let notify_agent = if !agent_id.trim().is_empty() {
                        Some(agent_id.to_string())
                    } else {
                        prev_agent.filter(|aid| !aid.trim().is_empty())
                    };
                    for worker in prev_workers {
                        if !next_ids.contains(worker.id.as_str()) {
                            finished.push((
                                runtime_id.to_string(),
                                notify_agent.clone(),
                                worker.clone(),
                                RecentSubagentStatus::Completed,
                            ));
                        }
                    }
                    if next_workers.is_empty() {
                        last_scanned.remove(runtime_id);
                    } else {
                        last_scanned
                            .insert(runtime_id.to_string(), (agent_id.to_string(), next_workers));
                    }
                    if let Some(aid) = notify_agent {
                        changed.push((runtime_id.to_string(), aid));
                    }
                }
            }
        }

        for (runtime_id, agent_id, summary, status) in finished {
            self.record_finished(&runtime_id, agent_id.as_deref(), summary, status);
        }

        changed.sort();
        changed.dedup();
        for (runtime_id, agent_id) in &changed {
            self.notify_live_change(runtime_id);
            self.publish_changed(runtime_id, agent_id);
        }
        changed
    }

    /// Record a finished subagent into the bounded newest-first ring buffer (T-1523).
    fn record_finished(
        &self,
        runtime_id: &str,
        agent_id: Option<&str>,
        summary: RuntimeSubagentSummary,
        status: RecentSubagentStatus,
    ) {
        let finished_at = nexus_common::now();
        let duration_ms = if summary.started_at > 0 && finished_at >= summary.started_at {
            finished_at - summary.started_at
        } else {
            0
        };
        let entry = RecentSubagentSummary {
            id: summary.id,
            who: summary.who,
            kind: summary.kind,
            task: summary.task,
            model: summary.model,
            runtime_id: runtime_id.to_string(),
            agent_id: agent_id
                .filter(|id| !id.trim().is_empty())
                .map(str::to_string),
            started_at: summary.started_at,
            finished_at,
            duration_ms,
            status,
            live: false,
        };
        let mut recent = self.recent.lock().unwrap();
        recent.retain(|existing| {
            !(existing.runtime_id == entry.runtime_id && existing.id == entry.id)
        });
        recent.push_front(entry);
        while recent.len() > MAX_RECENT_SUBAGENTS {
            recent.pop_back();
        }
    }

    /// Return recently finished subagents newest-first, optionally filtered by `agent_id` or
    /// `runtime_id` and bounded by `limit` (T-1523).
    pub fn recent_snapshot(
        &self,
        agent_id: Option<&str>,
        runtime_id: Option<&str>,
        limit: usize,
    ) -> Vec<RecentSubagentSummary> {
        let cap = limit.clamp(1, MAX_RECENT_SUBAGENTS);
        let agent_filter = agent_id.map(str::trim).filter(|s| !s.is_empty());
        let runtime_filter = runtime_id.map(str::trim).filter(|s| !s.is_empty());
        let recent = self.recent.lock().unwrap();
        recent
            .iter()
            .filter(|item| {
                agent_filter.is_none_or(|aid| item.agent_id.as_deref() == Some(aid))
                    && runtime_filter.is_none_or(|rid| item.runtime_id == rid)
            })
            .take(cap)
            .cloned()
            .collect()
    }

    fn publish_changed(&self, runtime_id: &str, agent_id: &str) {
        let Some(publisher) = self.gateway_stream.lock().unwrap().clone() else {
            return;
        };
        let event_id = format!("subagents:{runtime_id}:{}", Uuid::new_v4().simple());
        publisher.publish_projection(
            event_id,
            GatewayProjectionKind::RuntimeSubagentsChanged,
            nexus_common::now(),
            json!({
                "runtimeId": runtime_id,
                "agentId": agent_id,
            }),
        );
    }
}

/// Lifecycle handle for the shared daemon-wide `/proc` worker diff watcher.
pub struct ProcWorkerWatcherHandle {
    cancel: CancellationToken,
    task: Option<JoinHandle<()>>,
}

impl ProcWorkerWatcherHandle {
    /// Stop the watcher loop and await its clean exit.
    pub async fn shutdown(mut self) {
        self.cancel.cancel();
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }
}

impl Drop for ProcWorkerWatcherHandle {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

/// Spawn the single shared daemon-wide watcher that polls active runtime roots on `interval`,
/// runs `/proc` descendant scans on the blocking pool, and emits `runtime.subagents.changed`
/// projection wakes whenever external workers appear, exit, or their owning runtime stops.
pub fn spawn_proc_worker_watcher(
    store: Arc<Store>,
    registry: Arc<RuntimeSubagentRegistry>,
    interval: Duration,
) -> ProcWorkerWatcherHandle {
    spawn_proc_worker_watcher_with(
        registry,
        interval,
        move || {
            let store = store.clone();
            async move {
                AgentRuntimes::new(&store)
                    .list_active_runtime_pid_owners()
                    .await
                    .unwrap_or_default()
            }
        },
        |roots| scan_active_workers(&roots),
    )
}

/// Testable core for [`spawn_proc_worker_watcher`]: separates owner lookup and blocking `/proc`
/// scanning so unit tests can drive deterministic snapshots without touching the live OS table.
pub fn spawn_proc_worker_watcher_with<L, Fut, S>(
    registry: Arc<RuntimeSubagentRegistry>,
    interval: Duration,
    load_owners: L,
    scan: S,
) -> ProcWorkerWatcherHandle
where
    L: Fn() -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Vec<(String, String, u32)>> + Send,
    S: Fn(Vec<(String, u32)>) -> HashMap<String, Vec<RuntimeSubagentSummary>>
        + Send
        + Sync
        + 'static,
{
    let cancel = CancellationToken::new();
    let task_cancel = cancel.clone();
    let scan = Arc::new(scan);
    let tick_every = interval.max(Duration::from_millis(10));

    let task = tokio::spawn(async move {
        let mut ticker = tokio::time::interval(tick_every);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = task_cancel.cancelled() => break,
                _ = ticker.tick() => {}
            }
            if task_cancel.is_cancelled() {
                break;
            }
            let owners = tokio::select! {
                _ = task_cancel.cancelled() => break,
                owners = load_owners() => owners,
            };
            if owners.is_empty() {
                registry.reconcile_scanned_workers(&owners, HashMap::new());
                continue;
            }
            let roots: Vec<(String, u32)> = owners
                .iter()
                .map(|(runtime_id, _agent_id, pid)| (runtime_id.clone(), *pid))
                .collect();
            let scan_fn = scan.clone();
            let scanned = tokio::select! {
                _ = task_cancel.cancelled() => break,
                res = tokio::task::spawn_blocking(move || scan_fn(roots)) => {
                    match res {
                        Ok(map) => map,
                        Err(_) => continue,
                    }
                }
            };
            if task_cancel.is_cancelled() {
                break;
            }
            registry.reconcile_scanned_workers(&owners, scanned);
        }
    });

    ProcWorkerWatcherHandle {
        cancel,
        task: Some(task),
    }
}

fn sort_and_dedupe(entries: &mut Vec<RuntimeSubagentSummary>) {
    entries.sort_by(|a, b| {
        a.started_at
            .cmp(&b.started_at)
            .then_with(|| a.id.cmp(&b.id))
    });
    let mut seen = HashSet::with_capacity(entries.len());
    entries.retain(|item| seen.insert(item.id.clone()));
}
