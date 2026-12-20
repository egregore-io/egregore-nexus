# Silent native lifecycle and optional harness readiness

Nexus owns transport identity, lifecycle admission and native process restoration. The optional [harness-readiness operator tool](../integrations/harness-readiness/README.md) owns steady-state restart schedules, per-agent opt-in, retry windows and notification. Published Nexus does not run a continuous post-ready restart policy.

## Desktop CLI selection

On a desktop installation, the daemon exports `NEXUS_CLI` through
`current/runtime/bin/nexus` when the sibling `current` link resolves to
its own release. Launches that prepend the CLI directory to `PATH` use
the same stable path. Subsequent upgrades and rollbacks then take effect
on the next CLI invocation. Sessions launched with an older, versioned
path need one relaunch to inherit the change.

## Boot recovery and operator intent

T-880 boot recovery remains daemon-owned: restore or adopt exact recorded native conversations with bounded concurrency and persisted boot-attempt state. `revive_on_startup` controls this boot behavior. Successful native stability finishes that boot worker; an empty inbox, later exit or liveness poll does not enroll another continuous restart loop. Existing accepted-message transport opening remains a separate routing mechanism.

Desired running intent is independent of active/presence projections. Native readiness enrolls neutral intent even when boot revive is disabled. Operator Stop persists its tombstone and intent change in the checked identity transaction; a later observation or conditional recovery cannot clear it. Explicit operator Resume keeps its deliberate stop-clear behavior and native-plan validation. Corrupt or exhausted optional intent metadata refuses conditional recovery without preventing boot or operator Stop.

## Neutral recovery evidence and admission

An authenticated human admin/operator can read `GET /api/v1/agents/:agentId/recovery?sessionId=:sessionId`. It returns exact `{ agentId, sessionId, revision, desired, status, resumable }` from the daemon's `recoverySnapshot` method:

- `desired`: `running`, `operator_stopped` or `unmanaged`; revision zero is reserved for unmanaged intent, while usable managed revisions are positive JavaScript-safe counters below exhaustion.
- `status`: `running`, `exited` or `unverified`. Native ownership and exact transport facts determine this, not terminal prose or a model turn. A retained errored adapter may still own a live process. Uncertain/missing ownership is unverified unless the lifecycle mechanism has a matching attested cleanup/absence fact.
- `resumable`: a same-conversation conditional recovery is currently possible. It does not authorize a future action or assert that provider allowance has reset.

The optional tool submits the existing lifecycle endpoint with `{ sessionId, action: "recover", expectedRevision }` and a durable idempotency key. Gateway enqueues `harness.recover`; daemon `recover` accepts exactly `{ sessionId, expectedRevision }`. Under the existing lifecycle/spawn fences it rechecks the exact agent/runtime, desired running intent, revision, replacement and native absence. A claim advances the revision, and a newer Stop or replacement defeats native publication. It returns the same canonical session ID, never a fresh conversation.

A successor retains ownership after it exits: an older superseded session does not become eligible
again merely because no runtime is active or boot revival is disabled. Deliberate operator Resume
can select an exact historical session through its existing validation. Reaping a kernel-confirmed
owned child releases process resources without opening a replacement or changing recovery policy.

Conditional recovery does not clear Stop, reset a retry budget, choose a schedule, inject an initial/wake message or probe a model. The command journal and optional tool reconcile uncertain acceptance by replaying the original key/body, even if the claim itself already advanced intent. An unknown response is not proof of non-delivery. Current peer lifecycle forwarding is unchanged; the readiness tool targets the owning node's Gateway directly.

## Optional operator policy

The separate integration requires an explicit configuration and dedicated durable policy ledger. An agent is opted in only by its stable agent ID. It provides bounded restart windows, attempt caps, backoff, a next-restart memory cap through existing settings, and either conditional recovery or structured operator notification. Ledger reservations commit before HTTP, serialize one controller per ledger, survive process cancellation and retain ambiguous command keys through configuration changes. It uses the existing authenticated SDK; ordinary agent/system-agent credentials do not gain lifecycle authority.

Alive but unresponsive owners are observed/reported, not killed by a restart policy. An unavailable or uncertain owner remains held. A quota-related self-exit may be retried when native launch conditions permit; neither a quota reset timestamp nor native process readiness proves renewed provider allowance. No paid/model request is sent to test quota.

## Per-agent memory limits

Daemon-managed launches, resumes, and conditional recoveries resolve effective per-agent memory/task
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
  scope. Conditional same-conversation recovery requires the managed owner to have exited;
  an unhealthy or unresponsive owner that is still alive does not authorize recovery.
- **Honest fallback & adoption boundary:** existing adopted mux hosts and adopted `codex app-server`
  sockets keep their original cgroup limits until their next natural restart. On non-Linux hosts,
  environments where the user systemd manager is unavailable or stalls past the bounded probe
  budget, or when `NEXUS_NO_SYSTEMD_SCOPE=1`, launches fall back to direct spawn while still
  applying configured launch env.


## Qualification boundary

Focused source controls cover exact Stop/replacement/revision admission, persisted budgets, ambiguous command reconciliation, resource-setting reuse and native ownership. Native qualification separately uses isolated fake Claude, Antigravity, Codex and OpenCode protocols: crash/self-exit/blocked-native-open recovery, operator Stop negatives, retained conversation identity and zero synthetic native input/turns. Only an actual later fixture message may add one real input/completion. Provider quota is simulated as a native launch condition; no live account or allowance reset is claimed.

Runtime checks use disposable homes and containers with no operator harness credentials, live socket, host user-manager mount or port4100. The generic Docker helper's default host-harness mounts are not suitable for credential-free qualification. No full suites are required for this component; recorded focused checks identify exact source pins and limitations.
