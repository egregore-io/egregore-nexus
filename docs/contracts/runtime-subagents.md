# Runtime Subagents & External Workers Contract (T-552)

## Scope

This contract defines how the Nexus daemon and Gateway observe and expose live running subagents and external worker processes attached to active agent runtimes. Observation is strictly read-only and never participates in parent-turn orchestration, message delivery, or durable history.

## Public Surfaces & Wire Shape

Live subagents are projected as `subagents?: RuntimeSubagentSummary[]` on:
- `AgentRuntimeSummary` (daemon `agent.list`, `agent.show`, `agent.runtimes`; Gateway `/api/v1/runtimes`, `/api/v1/agents/:id`, `/api/agui/ws` `runtime.snapshot`)
- `MemberSummary` (Gateway `/api/v1/members`)
Command entries (`background_process` and `codex_exec`) contribute to background counts and busy status but are excluded from these subagent lists. The combined observation feed includes both kinds of work.

- Local daemon IPC query `local.runtime.subagents` (requires local operator authority; returns `{ byRuntimeId: Record<runtimeId, RuntimeSubagentSummary[]> }`)
- Gateway projection wakeup kind `RuntimeSubagentsChanged` (`"runtime.subagents.changed"`) with payload `{ runtimeId, agentId }`

Claude command completion is event-driven. A terminal task notification in the current native session’s queue retires the matching command immediately, even before another prompt. Rebinding reads the existing 64 KiB transcript tail. The last 256 finished command IDs prevent late stop snapshots from restoring those commands. Without provider evidence in the observed stream or replay window, Nexus cannot infer an exit from silence.

### `RuntimeSubagentSummary` Fields & Units

| Field | Type | Semantics |
| --- | --- | --- |
| `id` | `string` | Stable per-runtime identifier for deduplication (hook subagent id, Codex thread id, `screen-<idx>`, or `codex-exec-<pid>-<starttime>`). |
| `who` | `string` | Display label (role/nickname, screen row label, or `codex exec` / `codex exec (<dir>)`). |
| `kind` | `RuntimeSubagentKind` | `claude_subagent` \| `codex_thread` \| `codex_exec` \| `agy_subagent`. |
| `task` | `string?` | Optional bounded task preview (`<= 160` chars). |
| `startedAt` | `i64` (Unix **ms**) | Epoch milliseconds when the subagent/worker was observed starting (or OS process start time from `/proc/stat` `btime` + `/proc/<pid>/stat` `starttime`). Preserved across updates/reconciles; `0` if unavailable. |
| `model` | `string?` | Optional model identifier when provided by the harness/CLI. |
| `live` | `bool` | `true` for active entries returned by this contract (entries are removed on stop/exit/teardown). |

Entries within a runtime are sorted deterministically by `(startedAt ASC, id ASC)` and deduplicated by `id`.

### Ownership, Absent / Empty / Unavailable Meaning

- **Ownership key:** Every live entry is scoped to an active `runtime_id` (and mapped to `agent_id` for Gateway projection wakes). Stopped runtimes (`active == false` or `stopped_at != null`) always project `subagents: []`.
- **Empty (`[]`):** The runtime is active and currently has zero observed live subagents/workers.
- **Absent (`undefined` / omitted on wire):** Produced only by older daemons or fail-open Gateway enrichment when `local.runtime.subagents` is unavailable. Consumers must not fabricate counts from an absent field.
- **Unavailable / Error:** Gateway canonical reads fail open (returning the runtime/member payload without blocking on subagent enrichment). Per-agent snapshot clients must treat `unavailable` / `notFound` / `unauthorized` phases as non-current rather than presenting retained subagents as verified live.

## Supported Harness Evidence

1. **Claude (`claude_subagent`):** Observed via native `SubagentStart` / `SubagentStop` hooks matched to the runtime's bound root session, with bounded asynchronous transcript metadata enrichment (`task`/`model`). Cleared on session rotation (`SessionStart`), forwarder invalidation, or runtime teardown.
2. **Codex app-server child threads (`codex_thread`):** Observed via `CodexChildObserver` on `NotificationRoute::Child(thread_id)` **only after** `ChildLineage::identity` positively proves `ChildResolution::LineageVerified` (direct or transitive rollout-meta parent chain walking to the bound `main_thread_id`). Unresolved or unrelated foreign threads sharing an app-server process continue to flow on their existing unresolved `ChildAgentUpdate` lane and count **zero** in the parent subagent registry. Lineage resolution runs asynchronously on `spawn_blocking` and never blocks parent forwarding.
3. **External `codex exec` workers (`codex_exec`, Linux `/proc`):** Observed via `proc_workers::scan_active_workers` over active `(runtime_id, os_pid)` roots:
   - Offloaded to `tokio::task::spawn_blocking` with a 500 ms shared cache TTL.
   - BFS descendant traversal stops at other active runtime root PIDs (sibling fencing), excludes zombie/dead (`Z`/`X`) states, and stops beneath a matched `codex exec` worker so Node.js wrapper + native child binary count once.
   - A single daemon-wide lifecycle-owned watcher (`spawn_proc_worker_watcher`, 1 s interval, cleanly cancelled and awaited on daemon shutdown) diffs scanned workers per active runtime and emits `RuntimeSubagentsChanged` wakes on worker appearance, exit, or runtime stop/rebind so quiet runtimes converge automatically without per-Lens polling.
4. **Antigravity (`agy_subagent`):** Observed via foreign-conversation `PreInvocation` / terminal `Stop` (`fullyIdle != false`) hooks reconciled with live PTY screen subagent snapshots (`reconcile_screen_subagents`).

## Failure Behavior & Recorded Follow-Ups

- `/proc` read failures, missing rollout metadata, or IPC timeouts degrade fail-open without disrupting runtime lifecycle, message delivery, or parent turns.
- **Recorded non-blocking follow-ups (per operator disposition):** observer-incarnation fencing on delayed teardown (`R1`), hard upper bound on Antigravity screen-footer subagent count (`R3`), and pre-existing/new concrete harness-name boundary cleanup (`R7`) are tracked as follow-up work outside this fix-forward gate.
