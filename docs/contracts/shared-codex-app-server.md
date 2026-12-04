# Shared Codex app-server lifecycle (T-624)

Source contract; native/package qualification remains pending. A shared server is owned by its
daemon-managed process scope, not by one agent handle. Per-session retirement must never kill
the shared server or a sibling conversation. Compatible surviving server adoption remains
separate from each session's native thread, policy, authentication and input authority.

## Exact per-session retirement

A shared Stop captures the binding's client, thread, tracker, lifecycle and start lane. It closes
new input admission under the tracker writer-admission mutex without revoking the Published
owner. That owner and its notification forwarder remain available to issue an exact
`turn/interrupt {threadId,turnId}` and observe its terminal settlement. Only that interrupt
control retains admission while retiring; generic writes, queued starts and raw ACP input refuse.

An already-admitted start can be running before its response or started notification reveals its
turn ID. Stop waits on the same start lane, repeatedly checking for newly observed active turns.
An active turn is interrupted before waiting on the lane because an injection can hold the lane
through completion. Raw and queued native starts must both have settled before an idle proof.
Queued admission is tracked independently of model overrides; cancellation, timeout, missing ID
or unknown acknowledgement keeps that receipt uncertain. A correlated native ID is installed
into active-turn authority before its receipt becomes settled. A correlated RPC rejection is
a known failure; cancellation is not. Unknown receipts do not become success merely because
a later active turn was interrupted.

The bounded operation succeeds only with current exact ownership, verified native idle evidence
and no unsettled starts. It retains the start reservation through final same-lifecycle, same-owner
unbind, then revokes and aborts the captured forwarder. A replacement owner is never removed.
Refusal, revocation, disconnection, missing binding or uncertain settlement returns false; the
captured observer is retained with new input fenced when it still owns the binding. This is not
a successful detach, and it never turns missing evidence into idle.

The synchronous `kill` method acknowledges scheduling only. Without a Tokio runtime it refuses
before changing a shared owner. With a runtime it schedules the same bounded retirement while
keeping the captured native-control authority and observer live. `kill_and_wait` returns the
actual bounded settlement result. Generic loser/replacement cleanup remains non-interrupting;
graceful daemon detach remains non-destructive so native work can survive daemon restart.

## Qualification

Focused fake-socket controls require exact alpha-only interruption, delayed terminal settlement,
in-flight start acknowledgement gating and cancelled-start failure without false idle. A beta
sibling and the shared server must remain usable. These source controls do not replace native
scope-survival, current-main composition, package or restart qualification.

## Supervisor and operator result propagation (R4)

The native result is authoritative through every caller. `PtySupervisor` selects shared native
retirement before touching the viewer, PTY transport, terminal socket, screen or subagent facts.
The bridge invokes a short synchronous host completion only after native settlement, with its
exact lifecycle/start reservation still held and replacement excluded. Completion must not
re-enter the bridge. The supervisor snapshots the viewer backend and screen; its synchronous
viewer-publication guard and pointer checks refuse cleanup of a replacement seat. Only a
matching captured viewer is killed/unbound, then the native observer is revoked. Native failure
never becomes success because a viewer kill returned true. Sync Stop schedules this same full
sequence, so it cannot destroy a viewer before the native result is known. Forceful shutdown
detach uses the same path for shared sessions; ordinary survivable detach remains non-destructive.

`AppState::teardown_harness_row` distinguishes `Confirmed`, `NotTracked` and `Unconfirmed`.
`Confirmed` is the selected managed backend's successful teardown. `NotTracked` means no local
managed backend remains or its native owner is already stopped; it makes no claim that an
external process physically exited. `Unconfirmed` preserves a failed stop of a tracked live or
unknown native owner, even if its tracking disappeared after the failed attempt. Missing
supervisor/ACP service and an absent ACP session are `NotTracked`, not a permanent deletion error.

`admin.remove --kill` and deletion reject only `Unconfirmed`, before loop detach, offline
materialization, access purge, native archive, identity purge or a successful result. They may
clean already-untracked/offline metadata, so Stop-then-Delete and repeated removal remain valid.
Subagent facts clear for `Confirmed`/`NotTracked`, and remain on `Unconfirmed`. Durable operator
stop intent is independent of physical exit evidence; explicit no-kill removal stays unchanged.

After confirmed shared native Stop, a positively dead/disconnected companion viewer counts as
already dead; failed kill RPC on that dead viewer cannot trap retirement. Unknown viewer
liveness is not treated as dead. `MuxHarness::is_alive` is local connection liveness: a false
value does not independently prove that the mux-host OS process exited. Releasing a disconnected
viewer therefore confirms local cleanup, not host-process reap. Native terminal settlement is
still required; detached/disconnected host process reconciliation remains a separate residual.
A direct `detach_for_shutdown(false)` first attempts a positively
survivable shared detach. If that is unavailable, it uses the same native-first retirement path
before touching the viewer; ordinary survivable detach remains non-destructive.

Integration controls exercise the real shared native fake through the supervisor and AppState,
with recording true-returning viewers and real terminal seats. Refusal must retain viewer,
observer, live runtime metadata, grants and native descriptor/archive state. ACK alone is gated
separately from native terminal; successful alpha removal must wait for that terminal while
beta and the shared server remain usable. These are source controls until executed under a
fresh guarded grant.
