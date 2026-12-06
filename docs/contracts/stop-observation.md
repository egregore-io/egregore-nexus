# Explicit Stop: native terminal observation (T-937)

Stop interrupts the exact bound session. Its command acknowledgment proves only that the
adapter accepted the interrupt operation. It never proves that a native turn ended.
Lifecycle Stop/removal and ordinary prompt delivery retain their separate authority paths.

## Per-harness terminal evidence

| Harness | Evidence that can end the current main turn | Refusals and limits |
| --- | --- | --- |
| Headless ACP | A matched `session/prompt` response with `stopReason: cancelled` | Same connection and current request required; older unresolved work keeps state unknown. Local `session/cancel` enqueue is not terminal evidence. Strict delivery still rejects a cancelled prompt. |
| Headed Claude | Structured native root interruption naming the current hook prompt and assistant message ancestry | Requires captured source identity, append floor, prefix continuity and complete typed tail; rejects sidechains, foreign/stale roots, malformed tails and ambiguous ancestry. Rendered interruption text is not evidence. |
| Headed Antigravity | A matched root `Stop` with known `fullyIdle` | Ends the foreground turn even when `fullyIdle=false`; child liveness and reporting remain independent. Foreign, missing or ambiguous terminal records cannot end it. |
| Codex app-server | Existing exact-owner, exact-active-turn `turn/completed` or non-retrying terminal failure | RPC interrupt acknowledgment is not terminal evidence. Stale, sibling or replaced ownership cannot end the current turn. A registered pre-thread app-server reports unavailable and never falls through to PTY or ACP for observation or Stop. |

## Bounded fast path

Before explicit interrupt admission, the daemon requests a native observation burst: an
immediate retained wake and 25 ms polling for at most two seconds on headed observers.
Stop tries the optional composer lane without waiting. It does not stage or await a model
switch first; an unsafe model transition is refused immediately. Existing native-key,
viewer-input and 120 ms post-Escape write ordering fences remain.

A two-second watcher reads the current adapter observation every 10 ms. It can publish
only a strictly newer `verifiedIdle` revision from the captured owner. Missing ownership,
replacement, revision regression, shutdown or timeout ends the watch without inventing idle.
Refused/cancelled interrupt admission aborts the watcher. A successful admission retains only
this bounded, shutdown-cancellable task.

The private daemon stream adds lane `turn_observation` and frame `turn.observation` with
`sessionId`, the existing stamped queue observation and optional diagnostic `stopId`.
This lane is live only: no history, persistence, replay or cursor advancement; its empty
catch-up boundary uses cursor zero. The daemon advertises `turnObservation: true` in the
private ready handshake. Gateway omits this lane from hello and subscribes only after that
capability is advertised, so older daemons keep their existing stream and refresh behavior.
It introduces no public agent-update kind. Gateway treats it only as a wake to read current authority,
then projects the existing `queue.snapshot` through its session/owner/revision fences.
The usual periodic refresh remains the fallback for missed wakes or older daemons.
Clients keep the existing queue observation acceptance rules, even when the queue cursor
has not advanced. Neither an interrupt receipt nor the private wake directly clears a turn.

## Headed Claude model selection

A queued model/effort change waits for the current binding's native turn boundary
and releases the input lane between attempts. A missing or unread native fact
does not spend the bounded composer readiness budget. Stage and Enter still
check authority, current terminal observation, and the human-input fences. If
the composer cannot accept the command after verified idle, the request settles
as not sent, not a provider refusal. Only a correlated native confirmation
establishes a successful switch. The model state exposes a bounded pre-send
guard code without terminal text, tool data, or credentials. An explicit Stop
at an unproved boundary may retire an entirely unwritten selection only while
holding the input lane. Stop during a known open turn preserves the queued
selection, and Stop still cannot overtake a staged or partially sent switch.

## Timing diagnostics and evidence limits

Release logs emit bounded structured `stop.*` phases with `at_ms`, canonical session and/or
observation ownership, and native terminal metadata. `stop_id` is the first 16 hex characters
of SHA-256 of the caller's `clientMessageId` (request ID fallback when absent). It is only
correlation metadata. No message bodies, tool contents, credentials or raw request IDs are
logged. Native callbacks correlate through their exact observation owner and native turn;
they do not borrow the latest arbitrary Stop ID. Gateway logs an idle snapshot push only
after its fresh authoritative read passes the observation gates.

Retained real Claude evidence: the Dec 3 Stop accepted at 10:30:12.706 PHT has a structured
native interruption at 10:30:12.772 (+66 ms), while its local command completes at +123 ms.
The missing old-prompt Stop hook previously left observation open. A subsequent prompt's
Stop at +8.872 s is not cancellation latency. The minimized test fixture retains metadata
only. Retained Claude ACP evidence has a native interruption marker at +8 ms; a matched
ACP response timestamp was not retained, so it is not an end-to-end idle measurement.

Source controls and simulated-clock scheduling tests do not establish live latency. The
target is well under 300 ms from UI Stop to authoritative idle display; it must be checked
from paired release logs after qualification. Antigravity remains log-only on an existing
agent, with Owner pressing Stop after installation. One normal disposable Codex session is
authorized for a separate timing pair, using ordinary Nexus launch and existing auth,
without copying credential files; its exact runtime window and cleanup remain separate
from source qualification. No live latency result is claimed by this source change.
