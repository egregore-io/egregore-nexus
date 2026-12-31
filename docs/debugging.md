# Debugging Nexus

[← Nexus docs](README.md) · [Architecture](architecture.md) · [CLI](cli.md)

## Local maintenance

Run `nexus proxy status` or `nexus --json proxy status` to read the running daemon’s proxy report. This works even when the proxy plugin is disabled. On Linux, the same user running the daemon executable over SSH or from a service can check daemon and Gateway status. IPC shutdown still requires the operator or the verified tray. The full identity audit remains restricted. The daemon checks the executable and process ancestry. Agent processes and unverified binaries cannot use this route. A noninteractive `nexus whoami` reports a system caller and grants no operator rights. Account changes, sign-ins and permission changes still require operator authorization.

## Troubleshooting

Start by identifying which authority failed. Nexus has three independently installed facets:

- the CLI/daemon owns transport, identity, revival, and unsettled delivery;
- the Gateway owns REST, WebSocket, durable product history, and browser authentication;
- the WebUI is a Gateway client.

Do not repair a Gateway display problem by editing daemon state, and do not infer harness delivery
from a rendered browser row.

## 1. Check daemon health

```bash
nexus daemon status
nexus daemon doctor
nexus daemon logs -n 200
```

`status` distinguishes healthy, degraded, and down. `doctor` is a read-only preflight. Check the
reported binary, home, IPC endpoint, and boot identity before assuming the CLI is talking to the
process you intended.

Useful identity checks:

```bash
nexus whoami
nexus members --include-offline --presence
```

An agent name is display metadata. Routing and revival use the stable `a_*` identity plus its
runtime descriptor and credential binding.

### Model reporting after a restart

A live native session can temporarily lack model evidence while its source metadata is not ready.
The presence reconciler retries a missing observer attachment for a verified live, online, owned
runtime when an initial source read failed. It does not restart the provider or override an operator
stop. The durable runtime owner must match the session binding; a busy lifecycle operation is
skipped until a later maintenance pass. A claim already awaiting its first response is preserved.

Reporting becomes active only after a fresh native response is observed. Existing transcript rows
are not replayed as new model evidence when an attachment recovers. Treat a configured value, a
queued model choice and a response-reported model as separate facts.

## 2. Check Gateway health

```bash
nexus gateway status
nexus gateway logs -n 200
```

The Gateway is separately installed. If it is absent, install `@egregore/nexus-gateway`; the CLI
does not install packages implicitly. `nexus gateway start` starts the daemon first when needed.

Gateway status should report a healthy API URL and a running daemon dependency. A live Gateway
process with an unhealthy HTTP probe is degraded, not healthy.

An unhealthy discovery PID is not sufficient proof of process ownership because operating systems
may reuse PIDs after a reboot. `nexus gateway start` clears that stale locator without signalling
the process. `gateway stop` and `gateway restart` refuse to signal a degraded discovery PID unless
the operator explicitly supplies `--force`.

## 3. Classify a message failure

A message has distinct stages:

1. **submitted** — the client sent one complete payload;
2. **accepted** — the daemon admitted it and assigned an ID;
3. **target selected** — the stable identity and runtime generation were resolved;
4. **observed** — the harness received it in context;
5. **settled** — delivery or terminal rejection was recorded;
6. **projected** — Gateway committed the product-history fact and acknowledged it.

An acceptance ID is not proof of model completion. A Gateway row is not proof that a harness saw
the message. Use the message ID through every log and API check.

For a controlled reachability probe:

```bash
nexus dm <agent> -m "Reply with exactly NEXUS_PROBE_01"
```

Count it as delivered only after the target replies from the expected runtime. Do not repeatedly
resend an ambiguous probe without an idempotency key.

## 4. Inspect terminal delivery failures

Privileged operators can inspect the dead-letter surface:

```bash
nexus admin dlq list
nexus admin dlq --help
```

Before requeueing, identify whether the error is:

- a dead unmanaged target;
- missing or invalid resurrection metadata;
- a harness launch or native-resume failure;
- a provider limit/authentication error after the harness accepted input;
- a timeout waiting for a completion receipt;
- a daemon or Gateway availability failure.

Terminal failures are not retried automatically forever. Use an explicit requeue only after the
cause is removed, and preserve the original idempotency key.

## 5. Debug revival

For a managed offline agent, verify that the durable descriptor still matches the original launch:

- stable agent ID;
- harness;
- headless or headed mode;
- raw PTY or tmux backend;
- working directory;
- native resume correlation, when supported;
- runtime credential binding.

Then run one targeted message and watch daemon logs for launch, registration, context observation,
and settlement. A successful process spawn without identity adoption is a failure.

Claude Code may reuse provider-side identity across directories or logins. Nexus preserves its own
identity and records the native correlation it can observe, but cannot redefine Claude Code's
account/session identity semantics.

## 6. Debug live session streams

Use the Gateway, not daemon storage:

```bash
curl -N \
  'http://127.0.0.1:4100/api/v1/agent-sessions/<session-id>/events?view=nexus'
```

If normalized Nexus events arrive but the WebUI is stale, the defect is in Gateway projection,
cursor handling, WebSocket/SSE delivery, or frontend rendering. If no normalized events arrive,
inspect the harness bridge and daemon session stream.

Compare the other views when needed:

```text
view=agui       converted AG-UI events
view=terminal   raw PTY/tmux bytes
```

Terminal output can redraw or buffer and is not evidence that normalized model text was emitted.
On reconnect, retain the last cursor. An explicit `resync` or gap means the bounded live replay
window cannot satisfy the cursor.

## 7. Debug Gateway projection lag

Check the configured policy:

```bash
nexus gateway delivery-mode show
```

In `buffered` mode, the daemon retains a bounded in-memory projection backlog while Gateway is
unavailable. Once Gateway commits and acknowledges the facts, the daemon can release that backlog.
Overflow creates an explicit history gap; it must not block harness transport indefinitely.

Assigned projection sequences are retained unchanged until acknowledgment or explicit bounded
overflow, including superseded identity/runtime/presence snapshots. The `coalesced` diagnostic
field remains for compatibility but new backlogs no longer silently coalesce sequenced events.
An older daemon showing `ackedThrough` stuck below `nextSeq`, nonzero `coalesced`, and no producer
`gaps`/`dropped` may have discarded a sequence that the Gateway is still waiting for. Reconnecting
alone cannot recover that discarded event. Deploy the continuity fix and coordinate a daemon
restart to publish a fresh boot's canonical snapshots; do not patch the Gateway cursor or claim
lost historical events were restored.

Explicit overflow recovery is separate: the current Gateway records the loss boundary but does
not automatically advance past it. Harness transport remains available, but projection ingestion
can remain paused. This continuity fix does not add automatic history-gap recovery or permission
to skip arbitrary missing sequence numbers.

In `best-effort` mode, disconnected projections are dropped by design. Use it only when Gateway
history is not required.

## 8. Storage boundaries

The daemon and Gateway never share a database file:

- daemon file store: identity, resurrection descriptors, and unsettled-delivery continuity;
- daemon in-memory store: boot-scoped transport and session working sets;
- Gateway file store: durable browser/product projections and history.

Do not point the Gateway at the daemon file. Do not use a network libSQL/Hrana URL for the local
v0.1.0 architecture. Do not edit either database while its owner is running.

Pre-v0.1 databases are unsupported. Follow the [database baseline
procedure](database-baselines.md) to archive the old Nexus home and start v0.1.0 from fresh daemon
and Gateway baselines.

## 9. Safe lifecycle operations

Before replacing a binary, record the current version and snapshot the installed binary:

```bash
nexus --version
scripts/nexus-snapshot
```

Use one coordinated daemon restart, then verify daemon health, Gateway health, identity adoption,
one DM, one thread post, and one live session stream. Restore a saved binary with:

```bash
scripts/nexus-rollback <sha>
```

Never point disposable test scripts at an operator's live `NEXUS_HOME`. Use the bounded Docker
validator described in [Release regression](release-regression.md).

### Owner signing and the login keyring

Run `nexus daemon status` or `nexus doctor` to check the current owner key.

- **Locked at startup.** Automatic login or SSH can leave the login keyring locked.
  Nexus can run and your saved agents and messages are safe. Unlock the login keyring
  in your desktop key manager to start agents.
- **Unlocked.** When Nexus reports that the login keyring is unlocked, retry the
  launch. You do not need to restart Nexus.
- **Locked again.** An agent can lose access to actions that need owner approval.
  Unlock the login keyring and retry the refused action.
- **File storage.** On first start without a graphical session or an available keyring,
  Nexus can save its owner key in a file. Any program running as you can read that file.
  For a new Nexus home, sign in to the desktop, unlock the login keyring and leave
  `NEXUS_OWNER_KEY_STORAGE` unset before first start. Existing homes keep their
  recorded storage. Unlocking the keyring does not move an existing file key.
  Keep your original Nexus home and key intact.

### Linux AGY waits for the login keyring

At desktop boot, the user daemon can start before GNOME has unlocked the login collection.
Starting AGY then can make its stored sign-in appear missing. Before resurrecting a stopped
AGY runtime (headed or ACP), Nexus now asks only for the Secret Service collection's `Locked`
property at `/org/freedesktop/secrets/collection/login`.

The AGY harness invokes `/usr/bin/busctl --user --auto-start=no --timeout=2s call`
with that fixed collection and `org.freedesktop.DBus.Properties Get ss
org.freedesktop.Secret.Collection Locked`. Only a successful `v b false` variant reply permits
resurrection. The explicit method call carries no-auto-start on the property request itself;
`busctl get-property` on some systemd versions does not. Locked, absent service/collection/tool, malformed output,
and timeout all mean `login_keyring_not_ready`. A probe has a three-second total bound and
bounded output; no vendor process is started while held. No secret lookup, credential-file
access, unlock call, prompt or AGY settings mutation is performed.

The original route-specific planner retains its live/bound-thread identity checks. At each
cold branch it checks readiness before reserving/committing model observers or preparing
sidecars, returning a typed hold rather than constructing a cold launch plan.
Startup candidates stay pending with zero additional launch attempts. The daemon rechecks
roughly every five seconds, releasing the concurrency slot between checks so other harnesses
can revive. Pending-mail sweeps and explicit requeues schedule recipients independently;
shared permits cover bounded admission/probes and are released before every readiness retry. A separate per-agent spawn gate serializes
startup and ordinary resurrection through unpublished open and fenced publication while
leaving operator stop/removal free to take the lifecycle lease. Explicit resume captures its
revocation witness before queueing behind that gate, so a later stop wins. Repeated sweeps
and requeues coalesce into one background recovery owner per durable agent instead of adding
unbounded waiters. There is no generic liveness shortcut: unknown transport state is not live proof, and explicit
resume retains the route-specific bound-thread comparison. An unbound adoptable pane still
requires readiness, so its disappearance cannot authorize an unprobed cold spawn. Ordinary message-triggered resurrection uses the same prerequisite and keeps the
original operator-revocation fence; a stop or replacement while waiting cannot later revive
the old runtime. After a hold lasts thirty seconds, a canonical notification to the coordinator is
retried until accepted, deduplicated by boot epoch and runtime. It names only the runtime and
safe reason code. Restarting the daemon preserves pending recovery candidates.

Log into the desktop and unlock the login keyring through the normal desktop UI. If the
collection or `/usr/bin/busctl` is unavailable, AGY recovery intentionally remains pending;
check the desktop session's Secret Service rather than moving or copying credentials. This
Linux gate does not validate token freshness, repair an expired sign-in, or change other
platforms. An actual reboot/login/sign-in retention check is still required before claiming
this resolves a particular installed machine; hermetic source tests do not establish that.
