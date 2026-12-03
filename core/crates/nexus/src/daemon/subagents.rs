//! Thread-safe registry of live subagents and external worker processes per active runtime.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use nexus_contracts::{GatewayProjectionKind, RuntimeSubagentKind, RuntimeSubagentSummary};
use nexus_harness_core::LiveScreenSubagentSnapshot;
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

/// Thread-safe per-runtime registry of live tracked subagents, merged with `/proc` worker scans
/// on snapshot reads and emitting `runtime.subagents.changed` Gateway projection wakeups when
/// tracked subagents or scanned `/proc` workers change.
#[derive(Default)]
pub struct RuntimeSubagentRegistry {
    buckets: Mutex<HashMap<String, RuntimeSubagentBucket>>,
    /// Last scanned `/proc` worker snapshot per active `runtime_id`, storing `(agent_id, workers)`
    /// so the shared daemon watcher can diff appearances, exits, and runtime teardown/rebinds.
    last_scanned: Mutex<HashMap<String, (String, Vec<RuntimeSubagentSummary>)>>,
    gateway_stream: Mutex<Option<GatewayStreamPublisher>>,
}

impl RuntimeSubagentRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_gateway_stream(gateway_stream: Option<GatewayStreamPublisher>) -> Self {
        Self {
            buckets: Mutex::new(HashMap::new()),
            last_scanned: Mutex::new(HashMap::new()),
            gateway_stream: Mutex::new(gateway_stream),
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
    pub fn upsert(
        &self,
        runtime_id: &str,
        agent_id: Option<&str>,
        entry: RuntimeSubagentSummary,
    ) {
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
        let notify_agent = {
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
            (before != after).then(|| bucket.agent_id.clone()).flatten()
        };

        if let Some(aid) = notify_agent {
            self.publish_changed(runtime_id, &aid);
        }
    }

    /// Remove one tracked subagent by `subagent_id` from `runtime_id`.
    pub fn remove(&self, runtime_id: &str, subagent_id: &str) -> bool {
        let (removed, notify_agent) = {
            let mut buckets = self.buckets.lock().unwrap();
            let Some(bucket) = buckets.get_mut(runtime_id) else {
                return false;
            };
            let removed = bucket.items.remove(subagent_id).is_some();
            let agent_id = if removed {
                bucket.agent_id.clone()
            } else {
                None
            };
            (removed, agent_id)
        };
        if let Some(aid) = notify_agent {
            self.publish_changed(runtime_id, &aid);
        }
        removed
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
    /// preserving `started_at` on surviving entry IDs.
    pub fn replace_source(
        &self,
        runtime_id: &str,
        agent_id: Option<&str>,
        source: &str,
        entries: Vec<RuntimeSubagentSummary>,
    ) {
        let notify_agent = {
            let mut buckets = self.buckets.lock().unwrap();
            let bucket = buckets.entry(runtime_id.to_string()).or_default();
            if let Some(aid) = agent_id.filter(|id| !id.trim().is_empty()) {
                bucket.agent_id = Some(aid.to_string());
            }
            let before = bucket.sorted_summaries();
            let mut preserved_starts: HashMap<String, i64> = HashMap::new();
            bucket.items.retain(|id, item| {
                if item.source.as_deref() == Some(source) {
                    if item.summary.started_at > 0 {
                        preserved_starts.insert(id.clone(), item.summary.started_at);
                    }
                    false
                } else {
                    true
                }
            });
            for mut entry in entries {
                if let Some(&prev_start) = preserved_starts.get(&entry.id) {
                    entry.started_at = prev_start;
                }
                bucket.items.insert(
                    entry.id.clone(),
                    TrackedEntry {
                        source: Some(source.to_string()),
                        summary: entry,
                    },
                );
            }
            let after = bucket.sorted_summaries();
            (before != after).then(|| bucket.agent_id.clone()).flatten()
        };

        if let Some(aid) = notify_agent {
            self.publish_changed(runtime_id, &aid);
        }
    }

    /// Reconcile a live screen-visible subagent snapshot against hook-tracked entries for
    /// `runtime_id`, enriching `who`/`model` on hook entries and dropping screen-only entries when
    /// the footer count drops to `0` or disappears.
    pub fn reconcile_screen_subagents(
        &self,
        runtime_id: &str,
        agent_id: Option<&str>,
        snapshot: &LiveScreenSubagentSnapshot,
        now_ms: i64,
    ) {
        const SCREEN_SOURCE: &str = "screen";
        const HOOK_SOURCE: &str = "hook";

        let notify_agent = {
            let mut buckets = self.buckets.lock().unwrap();
            let bucket = buckets.entry(runtime_id.to_string()).or_default();
            if let Some(aid) = agent_id.filter(|id| !id.trim().is_empty()) {
                bucket.agent_id = Some(aid.to_string());
            }
            let before = bucket.sorted_summaries();

            if snapshot.active_count.unwrap_or(0) == 0 {
                bucket
                    .items
                    .retain(|_, item| item.source.as_deref() != Some(SCREEN_SOURCE));
            } else {
                let active_count = snapshot.active_count.unwrap_or(0);
                // Collect existing hook-tracked entries in deterministic order so screen rows can
                // enrich their `who` and `model`.
                let mut hook_ids: Vec<String> = bucket
                    .items
                    .iter()
                    .filter(|(_, item)| {
                        item.summary.kind == snapshot.kind
                            && item.source.as_deref() == Some(HOOK_SOURCE)
                    })
                    .map(|(id, _)| id.clone())
                    .collect();
                hook_ids.sort_by_key(|id| {
                    let s = &bucket.items[id].summary;
                    (s.started_at, id.clone())
                });

                let mut row_iter = snapshot.rows.iter();
                for hook_id in &hook_ids {
                    let Some(row) = row_iter.next() else {
                        break;
                    };
                    if let Some(entry) = bucket.items.get_mut(hook_id) {
                        if !row.who.is_empty() && entry.summary.who == "subagent" {
                            entry.summary.who = row.who.clone();
                        }
                        if entry.summary.model.is_none() {
                            entry.summary.model = row.model.clone();
                        }
                    }
                }

                // Preserve start timestamps across polls for screen-only rows.
                let mut prev_screen_starts: HashMap<String, i64> = HashMap::new();
                bucket.items.retain(|id, item| {
                    if item.source.as_deref() == Some(SCREEN_SOURCE) {
                        if item.summary.started_at > 0 {
                            prev_screen_starts.insert(id.clone(), item.summary.started_at);
                        }
                        false
                    } else {
                        true
                    }
                });

                let mut screen_idx = 0usize;
                for extra_row in row_iter {
                    let id = format!("screen-{screen_idx}");
                    screen_idx += 1;
                    let started_at = prev_screen_starts.get(&id).copied().unwrap_or(now_ms);
                    bucket.items.insert(
                        id.clone(),
                        TrackedEntry {
                            source: Some(SCREEN_SOURCE.to_string()),
                            summary: RuntimeSubagentSummary {
                                id,
                                who: extra_row.who.clone(),
                                kind: snapshot.kind,
                                task: None,
                                started_at,
                                model: extra_row.model.clone(),
                                live: true,
                            },
                        },
                    );
                }

                // If the status bar reports more active subagents than we have hook + detailed
                // screen rows for, surface generic live screen entries up to `active_count`.
                let current_total = hook_ids.len() + screen_idx;
                for _ in current_total..active_count {
                    let id = format!("screen-{screen_idx}");
                    screen_idx += 1;
                    let started_at = prev_screen_starts.get(&id).copied().unwrap_or(now_ms);
                    bucket.items.insert(
                        id.clone(),
                        TrackedEntry {
                            source: Some(SCREEN_SOURCE.to_string()),
                            summary: RuntimeSubagentSummary {
                                id,
                                who: "subagent".to_string(),
                                kind: snapshot.kind,
                                task: None,
                                started_at,
                                model: None,
                                live: true,
                            },
                        },
                    );
                }
            }

            let after = bucket.sorted_summaries();
            (before != after).then(|| bucket.agent_id.clone()).flatten()
        };

        if let Some(aid) = notify_agent {
            self.publish_changed(runtime_id, &aid);
        }
    }

    /// Clear all tracked entries and last-scanned worker state for `runtime_id`.
    pub fn clear_runtime(&self, runtime_id: &str) {
        let tracked_notify = {
            let mut buckets = self.buckets.lock().unwrap();
            buckets.remove(runtime_id).and_then(|mut bucket| {
                if bucket.items.is_empty() {
                    None
                } else {
                    bucket.items.clear();
                    bucket.agent_id
                }
            })
        };
        let scanned_notify = {
            let mut last_scanned = self.last_scanned.lock().unwrap();
            last_scanned.remove(runtime_id).and_then(|(agent_id, items)| {
                if items.is_empty() || agent_id.trim().is_empty() {
                    None
                } else {
                    Some(agent_id)
                }
            })
        };
        if let Some(aid) = tracked_notify.or(scanned_notify) {
            self.publish_changed(runtime_id, &aid);
        }
    }

    /// Clear all tracked entries of `kind` for `runtime_id`.
    pub fn clear_kind(&self, runtime_id: &str, kind: RuntimeSubagentKind) {
        let notify_agent = {
            let mut buckets = self.buckets.lock().unwrap();
            let Some(bucket) = buckets.get_mut(runtime_id) else {
                return;
            };
            let before_len = bucket.items.len();
            bucket.items.retain(|_, item| item.summary.kind != kind);
            if bucket.items.len() != before_len {
                bucket.agent_id.clone()
            } else {
                None
            }
        };
        if let Some(aid) = notify_agent {
            self.publish_changed(runtime_id, &aid);
        }
    }

    /// Clear all tracked entries belonging to `source` for `runtime_id`.
    pub fn clear_source(&self, runtime_id: &str, source: &str) {
        let notify_agent = {
            let mut buckets = self.buckets.lock().unwrap();
            let Some(bucket) = buckets.get_mut(runtime_id) else {
                return;
            };
            let before_len = bucket.items.len();
            bucket
                .items
                .retain(|_, item| item.source.as_deref() != Some(source));
            if bucket.items.len() != before_len {
                bucket.agent_id.clone()
            } else {
                None
            }
        };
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
                    if !prev_workers.is_empty() && !prev_agent_id.trim().is_empty() {
                        changed.push((rt, prev_agent_id));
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
                    let prev_agent = last_scanned
                        .get(runtime_id)
                        .map(|(aid, _)| aid.clone());
                    if next_workers.is_empty() {
                        last_scanned.remove(runtime_id);
                    } else {
                        last_scanned.insert(
                            runtime_id.to_string(),
                            (agent_id.to_string(), next_workers),
                        );
                    }
                    let notify_agent = if !agent_id.trim().is_empty() {
                        Some(agent_id.to_string())
                    } else {
                        prev_agent.filter(|aid| !aid.trim().is_empty())
                    };
                    if let Some(aid) = notify_agent {
                        changed.push((runtime_id.to_string(), aid));
                    }
                }
            }
        }

        changed.sort();
        changed.dedup();
        for (runtime_id, agent_id) in &changed {
            self.publish_changed(runtime_id, agent_id);
        }
        changed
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
