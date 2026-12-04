# Silent harness supervision

The daemon extends its startup-revive coordinator into the lifetime owner of each concrete managed runtime. A retained candidate describes desired running intent independently of the runtime presence/active projection. External pull clients without a concrete daemon transport are not enrolled.

## Authority and compatibility

The persistent identity `daemon_state` startup-revive plan and operator-stop tombstones are updated together in a checked transaction. Optional supervision metadata reads legacy candidates without a SQL migration. `desired` is `running` or `operator_stopped`; the enum leaves a future lazy-wake policy explicit. A private generation fences recovery episodes independently from process binding epochs. Candidate attempts remain the attempt authority.

Existing `revive_on_startup=false` is an explicit opt-out of the built-in automatic supervisor; operator launches/resumes remain available. A disabled configuration must not discard a capped episode or reset it when re-enabled. A narrow degraded boot never manufactures supervision from uncertain store state.

Only concrete, bound native readiness enrolls newly discovered runtimes. Initial ACP registration may precede readiness and is insufficient. Fresh-launch and deferred-Ready tails enroll under the lifecycle lease; a fallback inventory sweep discovers already live bindings. Healthy completion keeps a watcher even with an empty inbox and without any delivery loop or Lens window. On the first upgraded boot, an otherwise eligible previously-offline concrete runtime with no retained supervision is selected through the existing exact agent-id revive selector; an operator stop still excludes it. Existing desired ownership and caps beat inactive historical fallback selection.

## Recovery

Exit and debounced input-health detectors feed the same coordinator. They do not have an independent RAM restart budget. Pending-mail recovery also delegates supervised transports instead of running its old separate budget or permanently marking them lifecycle-dead after transient failure. Admission rechecks exact runtime/agent identity, replacement, operator stop and current native liveness under the lifecycle lease; a stale observation cannot kill a newly resumed process. Setup/approval waits retain their existing exemptions.

Before spawning, a due claim atomically checks the boot/episode, candidate state, retry deadline, stop tombstones and attempt limit. The existing unpublished native-open and fenced-publication pipeline owns recovery for every registered transport. Sleeping retries wait on internal committed-report notifications with a one-minute wall-clock reconciliation ceiling, rather than polling SQLite every 100 milliseconds. A late operator stop/reset wakes the sleeper after its durable mutation. The configured semaphore bounds native launch/readiness; publication releases it before the idle stability window. Same-agent serialization remains held during that window.

A failed automatic attempt persists its next retry deadline before waiting. If a checkpoint write fails, the retained `InProgress` claim stays reconcilable: native liveness and the same generation/attempt are rechecked under the lifecycle lease, then committed as healthy, backoff or capped without charging a new claim. Storage uncertainty never licenses a second launch. Exhaustion retains the failed record and cumulative attempt count across reboot, configuration toggles and messages. Transient native-open/readiness failures then enter paced process-only retry: 5, 10, 20, 40, then at most one attempt per 60 minutes. Its durable Backoff deadline is the authority; a reboot or message cannot start a fresh burst. Permanent resume/setup/identity rejections stay capped until corrected. Successful native stability closes an episode; a later unexpected exit can begin a fresh budget. Adoption must survive the same interval before it resets a later failure budget. Boot capture only renews a certified Respawned budget; an Adopted record by itself preserves prior attempts through reboot and configuration changes. Planner rejections fail closed with bounded public diagnostics, never subprocess error text.

An explicit operator resume validates its native plan before one deliberate budget reset. Its own revocation epoch is refreshed after clearing the stop; a newer stop still defeats publication. Failed native open can then be retried by the same supervisor. Successful tails update readiness without resetting the budget again. Ordinary messages, polls and reconnects cannot reset a budget or advance a paced deadline.

Ordinary ACP ensure handles cancellation inside the service that still owns the exact opening adapter. It cancels resume/open/native-id acquisition, revokes observation, and awaits that adapter's cleanup outside the lifecycle lease before returning. Publication remains fenced and a same-runtime successor is never looked up or killed. Cleanup has a five-second bound; an unconfirmed cleanup returns an explicit error and never a publishable receipt. Other existing callers retain their prior open semantics.

Shutdown fences detectors/claims synchronously before teardown. Only this coordinator's exact charged reservation (boot epoch, agent/runtime, generation and attempt) may be refunded once; retained claims from earlier controllers remain charged. The ownership stamp is allocated before the checked claim commits and retained across interrupted drains. Known native failures are marked nonrefundable before checkpoint waits, including when persistence fails; shutdown cannot turn those failures into free retries. An unfinished paced claim returns to a persisted paced deadline, preventing repeated graceful restarts from creating launch bursts. Refund persistence is best-effort within a bounded 500ms window after worker drainage. A contended or unavailable writer leaves the durable unfinished claim unchanged for later reconciliation; no detached refund runs after shutdown returns. Independent mux and PTY scopes declare `Before=nexus-daemon.service`, which reverses system shutdown order without `PartOf`, `BindsTo` or `Requires` stop coupling. Scope survival on an ordinary daemon restart remains intact.

## No recovery input

Supervision only restores native transports, observers and delivery machinery. A quota-related self-exit uses the same paced recovery without parsing terminal prose. Native process readiness does not assert that provider allowance has reset. Already-terminal provider-limited deliveries remain terminal; no model request is sent to test quota. It sends no wake/restart notice, synthetic system/user prompt, initial prompt or probe turn. Previously uncertain injection remains an unknown outcome and is not replayed. Only real accepted messages may subsequently drain through their existing delivery path. Readiness and stability never require a model response.

## Health projection

`AgentRuntimeSummary.supervisionReport` is optional and independent of presence, current work and native model evidence. The report contains:

- Positive JavaScript-safe durable `revision`.
- `state`: `watching`, `restarting`, `backoff`, `capped` or `disabled`.
- Cumulative `restartAttempts`, positive immediate burst `attemptLimit`, and JavaScript-safe `updatedAtMs`. Paced attempts can exceed the burst limit without refilling it.
- Optional `nextRetryAtMs`, permitted only in `backoff`; actual scheduled retries always supply it.
- Optional closed reason enum; no arbitrary exception, prompt, credential, private generation or ownership token.

Committed report changes emit `runtime.supervision.changed` with exact `agentId`/`runtimeId`. Gateway v12 stores an independent report/revision and applies report-only changes without asserting liveness or replacing model evidence. Runtime descriptors and snapshots hydrate the report; older revisions and foreign owners cannot overwrite the exact target. Current supervised stopped/capped rows are readable with `includeStopped=true`; history is evidence, not a new execution authority.

Lens preserves this typed field through its portable SDK, bridge and snapshot reducer with a separate supervision high-water mark. A stale model report cannot erase newer supervision or change retained presence/model evidence. The daemon is the sole recovery owner; Lens agent health presents its report and never starts its own restart loop. Absence of a report does not mean healthy. A replaced historical runtime must not supply another runtime's health.

## Per-agent memory limits

Daemon-managed launches, resumes, and supervised restarts resolve effective per-agent memory/task
limits and launch env (`global < harnesses.<harness> < agents.<agentId>`) from `nexus.toml`
overlaid by `$NEXUS_HOME/agent-memory.json` (updated live via
`GET/PUT /api/v1/admin/settings/agent-memory` and per-agent
`GET/PUT/DELETE /api/v1/admin/settings/agent-memory/agents/:agentId` without killing running
agents).

- **Default bounds & per-agent modes:** `MemoryHigh=2G` (soft throttling) and `MemoryMax=3G` (hard
  per-agent cgroup ceiling), optional `TasksMax` (`1..=1_000_000`), plus `GOMEMLIMIT=1500MiB`
  (normalized at launch emission to `1572864000B`, validated with Go's integer-byte /
  `B`/`KiB`/`MiB`/`GiB`/`TiB` grammar within `1..=i64::MAX`) and `GOGC=50` on `agy` launches across
  headed mux and headless ACP. Per-agent overrides support
  `inherit` (clears stored override), `custom` (overrides `memoryHigh`, `memoryMax`, `tasksMax`,
  `agyGoMemLimit`, and/or `env`), and `none` (explicitly disables `MemoryHigh`, `MemoryMax`,
  `TasksMax`, and `GOMEMLIMIT` even when global or harness defaults are configured).
- **Scoped owner enforcement:** on Linux with `systemd-run --user --scope` available (probed via a
  bounded 2 s non-blocking, cancellation-safe check) and `NEXUS_NO_SYSTEMD_SCOPE != 1`, configured
  `MemoryHigh`/`MemoryMax` limits are normalized to canonical decimal byte counts (or `"infinity"`)
  and `TasksMax` is emitted as `--property=TasksMax=<n>` on transient user scopes for headed
  `nexus-mux` hosts (including Claude, Antigravity, Hermes gateway, and OpenCode plugin viewers),
  `codex app-server` owners, and all headless ACP child owners (wrapped in per-agent
  `nexus-acp-<agentId>-<pid>-<nonce>.scope` units). Headless ACP and `codex app-server`
  launches with `none` overrides skip scope wrapping directly, while headed `nexus-mux` retains
  its `Before=nexus-daemon.service` survival scope without memory/task properties.
- **Aggregate OOM & recovery boundary:** `MemoryHigh` throttles aggregate scope memory and
  `MemoryMax` enforces the aggregate cgroup hard cap without setting `memory.oom.group=1` (kernel
  cgroup v2 default is `0`). Reaching `MemoryMax` may therefore trigger a kernel OOM kill of an
  individual descendant process while leaving the scope root alive, rather than stopping the entire
  scope. Existing bounded supervision and same-conversation recovery only run if the managed owner
  process actually exits or becomes unhealthy.
- **Honest fallback & adoption boundary:** existing adopted mux hosts and adopted `codex app-server`
  sockets keep their original cgroup limits until their next natural restart. On non-Linux hosts,
  environments where the user systemd manager is unavailable or stalls past the bounded probe
  budget, or when `NEXUS_NO_SYSTEMD_SCOPE=1`, launches fall back to direct spawn while still
  applying configured launch env.

## Qualification boundary

Source regression controls cover empty-inbox exits, transient retries, stop during backoff, durable caps and config toggles, replacement across boots, permit release, report ownership/revisions and parser independence. Passing those controls does not alone prove native harness JSON silence. Release qualification must separately inspect the managed harness record: recovery adds zero user/system input records and zero turns, then one real accepted message produces exactly that message once. No live-operator harness is used by these source tests.
