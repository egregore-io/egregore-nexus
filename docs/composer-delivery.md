# Session composer delivery

An ordinary session Send uses `harness.prompt` immediately. Admission depends on the
concrete adapter: headed Claude and agy independently declare native composer queues,
bound Codex app-server declares non-cancelling native steering, and headless ACP
retains ordered messages in Nexus until its main-turn boundary. See the
[per-harness contract and live observation gates](contracts/busy-input-delivery.md). A client must not choose strict steer merely because
its activity display says the agent is busy. That display can be stale by the time
the request arrives. Explicit steer remains a separate active-turn operation.

Native automatic delivery is unsupported. Gateway prompt
ingress and daemon prompt ingress reject non-null `delivery` and `modelSelection`
options rather than silently discard them and send an ordinary prompt. Clients
must preserve configured intent or report unsupported operation. Omitted options
retain the default admission for that backend (native queue where supported, boundary
prompt otherwise); no WebSocket activity is required
to decide how ordinary Send is delivered.

On a headed Codex or Claude session, typing `/model <id>` submits
`_nexus/session/queue_model_switch` against the exact agent and session. The
Gateway applies the same configuration scope and target access checks as the
structured model switch. A legacy name must resolve to one canonical identity.
The HTTP response and WebSocket `input.ack` carry the `sessionId` and the
`modelSwitch` state returned by Core. The acknowledgement creates no prompt,
turn or durable composer queue entry. After an unsupported operation or lost
acknowledgement, the Gateway returns the error without retrying the mutation.
The WebUI displays the requested model beside the composer and restores a rejected
command to an empty draft so the operator can correct it.

Steer dispatch applies the same validation before reviving or calling a harness.
Queue redirection preserves the original request JSON, so converted pending rows
(including previously persisted redirects) cannot bypass rejection by changing
command kind. Ordinary explicit steer and redirects with omitted/null options
retain their existing behavior.

Codex `turn/steer` acknowledgement means queued native input, not model consumption.
The accepted-input presentation and successful steer result wait for the matching
native user-message record, not the RPC response or unrelated turn output. That
record establishes native history admission; it does not by itself prove the
provider sampled the input. Tool work can delay recording, and interruption can
discard acknowledged pending input. Nexus never blindly resends that input.

After the serial forwarder processes a terminal, unresolved input-receipt waiters
for that exact turn settle as unavailable instead of holding the steer lane until
the 600-second receipt ceiling. Earlier recorded receipts still succeed; a newer
turn is untouched. This deliberately uses projected terminal ordering, not early
reader activity: an earlier input record may still be behind a blocked sink.
Indefinitely blocked projection remains a separate limitation. Protocol-fixture
tests cover gated history admission, interruption without a receipt, and a later
successful steer; they do not certify live provider completion.

## Exact session dispatch and Gateway carriers

Daemon and Gateway HTTP `prompt`, `steer`, `interrupt`, `compact`, and queue-mutation requests accept optional
`expectedSessionId` together with a nonempty stable `agentId`. Explicit null, empty,
non-string, or partial selectors are invalid before durable enqueue or mutation
effects. Omission preserves existing name/id resolution and revival for ordinary prompts.
Model controls require an existing session. The selector is `expectedSessionId`, not an unrelated HTTP `sessionId` field. This contract does not establish Lens carrier integration.

Agent-session WebSocket input, steer, interrupt, queue mutation, and structured
command frames require nonempty `agentId` and `expectedSessionId` matching the
connection's canonical observe-response binding. A generic or bus socket is not a
name-only escape for session commands. Read-only command catalogs and bus-mode
DM/post/publish behavior are unchanged. `session.bound` is emitted before queue or
AG-UI pumping and means transport binding only, not a run event or native readiness.
The retained browser source captures that pair per connection, checks a session-path
URL against it, ignores closed-connection callbacks, and refuses unbound/disconnected
sends without falling back to name-only HTTP. Explicit partial/conflicting caller
identity is rejected, never overwritten. Rejections propagate to preserve the draft.

Exact HTTP/WS success receipts must name the actual matching session. Missing or
foreign identities report an unconfirmed outcome, not a fabricated request echo.
Structured `command.ack` retains its pre-dispatch validation meaning; `command.done`
cannot report success for a mismatched result. Structured compact still uses the
compact endpoint and its existing scheduling/timeout, not the normal prompt queue.

Exact dispatch resolves the authoritative active agent runtime and verifies that
its transport session is owned by that agent and matches the selector. It never
calls `ensure_alive` or substitutes a newer runtime. Successful routed responses
include the actual resolved `sessionId`; this is routing evidence, not proof of
native admission, lifecycle exclusion, or completion. A durable S1 row that reaches
dispatch after a same-agent S2 rebind fails without reaching S2. Existing scheduling
can still leave that old row waiting behind a busy lane; no immediate rejection is
promised while it has not reached dispatch.

New queue mutations resolve identity inside the same identity write transaction as
their application. Split-store transport rows supply only a matching owned session
description; they are not queried from the identity transaction. Committed mutation
receipts replay before new target resolution, even after rebind. Reusing their client
id with another selector conflicts; omitted legacy canonical JSON gains no null key.

Prompt-to-steer conversion preserves the original request bytes, selector, and retry
identity. Exact redirect rejects a legacy row lacking the selector or a conflicting
selector; it cannot retrofit exact authority into an unbound command. Omitted legacy
redirect remains compatible. Unsupported delivery/model intent is still rejected at
dispatch, including converted rows, without a native operation.

## Historical queue reads and reconnect binding

Queue reads accept the captured stable `agentId` and `expectedSessionId`. A
retained inactive session may still be inspected after its agent moves to another
session; this grants no dispatch or mutation authority. Exact observe connections
use the same retained ownership and do not warm or revive an agent. Missing,
partial or conflicting ownership fails closed instead of selecting its replacement.

Queue entries, transitions and receipts keep the original validated command
binding. Filtering happens before the bounded queue viewport, and filtered global
events still advance the scanned cursor. This is queue/receipt recovery, not
transcript isolation. On a non-gap queue-event page, `nextSeq` is the last scanned
cursor; on a gap page it remains the first surviving sequence for rehydration.
Optional `errorCode` preserves structured terminal errors;
`correlationOwned` is computed for the authenticated reader, not supplied by a
client. A matching client ID alone does not prove that a shared queue row belongs
to that reader. Cookie identity is resolved without registering or rebinding it
during a read; absent or ambiguous identity cannot authorize correlation.

Failed transitions schedule the existing coalesced snapshot refresh, as queued
transitions do. A sparse failure event or failed refresh does not establish that
native submission had no effect. Clients must retain the original pending input
identity after an unconfirmed acknowledgement, including a later HTTP conflict
or authentication error. Reconnect may replay that identity under the existing
journal fence; it must not manufacture a fresh-ID retry.

Validated exact terminal evidence can retire the original transport operation.
An unknown command ID additionally requires current authenticated caller ownership;
an already known command association must match. A failed terminal is not native
nonacceptance proof, and viewport absence is not a terminal fact. Consumers keep
their pending/draft projection separate from queue state and native model truth.
These are client evidence requirements, not a new daemon status or native ACK.

## Adapter observation on queue snapshots

The optional `observation` on an exact queue snapshot carries the adapter's own
turn state, session, capability and, when available, opaque binding owner and
evidence revision. Queue position and activity have separate versions: an idle
or busy observation can change without a queue transition. Unknown or unavailable
evidence is not idle, and an observation does not reserve native admission.

Subscribed lanes reuse the existing shared snapshot refresh at a bounded cadence,
including when transition pages are empty. This bounds refresh requests, not
network latency. Historical sessions receive their own evidence, never the active
replacement's state. Consumers compare revisions only within the same owner and
discard observations from superseded reads without discarding independent queue
facts.

New redirect mutations use capability captured from the selected adapter, checked
against the transaction-resolved session after committed replay. Stored harness
names and caller-supplied fields cannot grant redirect support. This check is not
an atomic native reservation; actual dispatch still validates its admission.

## Codex native activity and request ownership

The existing JSON-RPC reader updates native turn authority before forwarding a
notification to display processing. An earlier blocked display write therefore
does not prevent a subsequently read terminal notification from clearing its
turn's activity. Accepted events, ordered output and receipt/completion settlement
remain on the serial forwarder; native activity ingestion is not a receipt.
Retryable native errors retain activity. Bounded terminal facts prevent delayed
acceptance responses for recently completed turns from reopening them, and delayed
projection settlement cannot overwrite a newer turn's native state.

Each binding attempt captures a private owner before asynchronous setup. Its
provisional observations cannot replace a published binding; publication validates
the captured attempt, and teardown revokes it. Resume-response seeding cannot
overwrite newer native observations received during the request. Captured receipt
and projection work stays with its original owner after replacement.
Provisional thread summaries are bounded; exceeding that bound revokes the setup
attempt rather than turning discarded native-open evidence into an idle binding.

Setup requests use provisional-owner admission checks too. A private per-session
setup/persistence gate orders sidecar writes, publication and the existing deferred
thread-registration callback. An old write already in progress finishes before
the replacement persists and publishes; an old callback starting afterward fails
its captured-owner check. Registration remains deferred until after launch. Its
existing bounded retry can delay replacement setup, but holds no native request
admission or receipt lock. This is ordering across existing stores, not a new
cross-database transaction or an exactly-once external-effects guarantee.

Construction and retirement also coordinate use of the deterministic session
endpoint. Replacement setup waits for previous owned-child cleanup before
starting or adopting at that path. Revocation remains immediate; a stalled setup
can be cancelled without leaving its child for the replacement to adopt and then
lose. Normal daemon-restart adoption remains available.
The same-path process-exit regressions exercise Unix. Non-Unix abnormal-drop
cleanup retains its existing direct-child kill behavior; these tests do not
certify a synchronous Windows process-exit boundary.

Prompt, steer (including its expected-turn retry), compact and interrupt capture
that owner before waiting. Writer readiness precedes a short shared ownership
check and local `SplitSink::start_send` admission. If replacement wins first, the
old request cannot enter that slot. This is local admission, not proof that bytes
were written or that Codex accepted them. The ownership guard is released before
flush and response waits; a backpressured writer can still delay a control request.

Cancellation removes only the original pending response correlation. Before local
admission it leaves no request frame; afterward it does not retract an admitted
frame or establish retry-safe rejection. A later flush may deliver that original
frame. The durable journal applies the separate prompt/steer attempt policy
described below; local native admission is not a durable receipt.

This reuses the existing reader, tracker and serial notification channel. It does
not bound that channel during an indefinitely stalled sink, guarantee progress
when native input itself is unavailable, or prove the cause of a historical
stall. No new automatic-delivery mode is enabled.

## ACP observed prompts

The strict `prompt_observed` path waits for the correlated ACP `session/prompt`
response instead of reporting success when a background relay is spawned. In this
protocol that response is completion-bound evidence, not an early acceptance ACK.
Request construction, input echo, quiescence and local cancellation do not supply
that success boundary. Unsupported adapters fail explicitly.
Hermes's recognized queue-only acknowledgement is not completion evidence, even
when unrelated model output has arrived; strict delivery reports uncertainty
rather than promoting that acknowledgement into success.

This path takes the existing turn's buffered output before releasing its turn
serialization, awaits the caller's original accepted-input event sink, then emits
the retained output in order and its completion marker. Sink completion establishes
local ordering, not remote delivery or durable persistence. Strict output cannot
leak into a legacy relay waiting for the same engine; legacy prompt/bus streaming
and explicit steering retain their separate behavior.
After successful protocol completion, this call no longer counts as active merely
because its presentation sink is blocked. The observed call itself still waits for
ordered presentation; failure or cancellation does not establish verified idle.

Strict output is consequently delayed until the correlated response. The existing
event buffer remains unbounded; this change does not establish streaming parity or
fix that memory limitation. Post-submission errors and missing responses do not
prove that nothing happened. The ordinary durable attempt fence below preserves
that uncertainty rather than permitting an automatic duplicate prompt.

## Headed Claude hook observation and receipts

The existing forwarder records ordered hook facts with their native session,
optional prompt identity and record offset before awaiting display output. A
validated UserPromptSubmit opens native activity, including manually entered
input. Tool output, transcript stop reasons and presentation counters cannot
close it. Matching terminal hook evidence closes its own turn without clearing
a newer turn. Complete hook records remain usable before a partially appended
suffix; missing, truncated or conflicting evidence does not fabricate idle.

Launch, revival and adoption capture fresh observation owners. Old forwarder
attachments, cleanup and replayed offsets cannot replace a current owner's
facts. A fresh unresumed launch establishes native session identity from a valid
new SessionStart, not an old sidecar value. SessionStart alone is not idle proof.

Programmatic input registrations retain their owner, native session and eligible
hook offset. The same record provenance flows into asynchronous accepted-input
matching. A fresh owner's valid SessionStart can establish its pending identity;
foreign or historical same-text records cannot consume that registration.
A native-queued prompt is admitted once its matching acceptance callback finishes;
that admission is input acceptance, not a terminal fact. A completion-bound send-turn
delivery still requires its terminal fact. Submit and Stop in one poll pass cannot return
success while acceptance presentation is blocked. Terminal-only output does not
substitute for the input receipt, and timeout cleanup does not retract a write.

These facts are observed, not an atomic reservation against direct human input.
A human may start a turn after the latest observation but before a terminal
write. Without a native caller token, concurrent identical manual text cannot
always be distinguished from programmatic input. Missing optional prompt IDs
also limit ambiguous overlapping-turn correlation. File/store reads may stall
before ingestion; this does not promise bounded freshness or credentialed
real-binary acceptance. The tests use controlled hooks and disposable raw/tmux
process seams.

## Internal adapter turn observations

The existing execution adapter exposes `verified_idle`, `native_open`, `unknown`
and `unavailable` independently of queue cursors and transport presence. A bound
observation carries an opaque owner and a revision of its evidence; reading the
same facts does not advance that revision. Owner identities are equality scopes,
not sortable clocks. Unsupported observation defaults to unknown without a made-up
owner, rather than declaring every unobserved session busy or idle.

Codex idle requires positive native completion or validated thread initialization
or resume evidence; an empty compatibility response is not such evidence. Claude
uses the ordered hook facts described above. Generic ACP supplies completion-bound
responses, not native turn-start notifications: enqueueing a request is unknown,
and a sole positively completed request can establish idle. A deferred response,
error, dropped caller or unresolved overlapping request cannot prove idle. Socket
loss is unavailable and cannot alter a replacement owner's observation.

This is an internal observation method, not a new activity service or public
readiness guarantee. Existing scheduler activity, adapter capability and native
admission checks retain their responsibilities. Unknown observations do not add
permanent scheduler blockers; established open work is not cleared by missing
evidence. No snapshot reserves input against a later native or direct-human turn.

## Durable prompt and steer attempts and uncertain outcomes

The existing `command_intents` identity-store journal protects ordinary prompt
and explicit steer attempts (including redirected rows), and retained automatic
rows against replay, independently of the
boot-scoped transport database. This does not enable automatic delivery:

- `claimed` without `started_at` means the worker has not armed admission. An
  expired claim may be reclaimed.
- For `harness.prompt` and `harness.steer`, `started_at` means **may have attempted native delivery**.
  It is persisted before execution, under command id, claim timestamp, attempt
  number, the captured lease value, and an unexpired current lease. It is not an
  acceptance receipt. Prompt slash-compaction uses the same attempt protection.
- Once armed, no generic or session-prompt claim path may reclaim the row. Generic
  shutdown retry and legacy settlement helpers cannot clear or overwrite its fence.
- Only exact-claim, proven pre-entry nonacceptance may defer the same row. Its
  original queue position and id are preserved. No general error or timeout is
  reinterpreted by message text as retry permission.
- Expiry or shutdown of an unresolved, armed native receipt for a tagged prompt
  records the outcome privately and keeps the command at its last written or
  queued status. Older untagged prompts and explicit steer use
  `DELIVERY_UNCERTAIN` (`-32011`). The agent may still receive the message.
  The command's terminal state prevents automatic retry.
- When the harness proves that nothing was written and that waiting would not help, as after a
  model change that could not be made, the command ends with the harness's own reason. It is not
  retried and is not reported as uncertain.
- A terminal program can stop reading and painting for many seconds and then work through every
  key it was sent. Before a second Enter, before clearing and before typing a message again, the
  terminal driver therefore asks the one delivery confirmation (proxy, the program's own file,
  recording) and requires that the program has painted since the last key. Without either, the
  outcome is `DELIVERY_UNCERTAIN` and nothing more is typed. Every second Enter or taken-back
  text is logged as `delivery.typed_again`, every refused repetition as `delivery.retype.refused`.
- Uncertainty receipts remain as unresolved delivery obligations and are excluded
  from ordinary terminal-result retention. Known outcomes retain normal bounded
  retention. This does not promise deduplication after a known receipt expires.

A crash between arming and the native call can therefore report uncertainty even
when nothing was sent. This conservative tradeoff prevents automatic duplicate
delivery; it is not an exactly-once external-effects guarantee. Restart tests
reopen the actual split daemon identity database, not an in-memory mock.

Within a running worker, one private attempt permit orders a reporting deadline
against adapter entry after asynchronous preflight. If the deadline closes that
permit first, the detached preflight cannot invoke the adapter later. If adapter
entry wins, a timeout or general error is potentially accepted and is reported as
delivery-uncertain. Execution remains detached on a reporting timeout so a store
statement is not cancelled midway; late completion cannot overwrite the terminal
uncertainty. A typed shutdown-before-entry result may release its exact claim.
The short shutdown exclusion is released after the adapter's first poll, not held
through its later I/O or receipt wait.
Steer claims use that same shutdown boundary. Pending and pre-entry-deferred steer
rows remain pending for the next worker lifetime, not repeatedly claimed during
drain. An already entered steer retains its owned settlement work.

This retains the original command's replay protection, not an indefinite block on
all subsequent commands for that session. Native activity and existing admission
rules still govern later work. Strict `ACTIVE_TURN_REQUIRED` from steer remains a
known rejection with no prompt fallback. Other errors after entry are uncertain.
The dedicated steer lane retains a 630-second final report ceiling within its
660-second lease, preserving completion-bound ACP interrupt-and-send (600 seconds);
it does not apply the ordinary prompt's 45-second limit to those adapters.
Interrupt and standalone compact retain their existing delivery policies.

The combined native-auto admission/lifecycle path, its capability advertisement,
and active-eligible scheduling remain disabled until their combined tests pass.
Pre-existing unstarted automatic rows are explicitly rejected without native
delivery; already-armed rows remain uncertain rather than being re-executed.


## Bus delivery during native questions and approvals

When the hook decision broker has an open question or approval for a headed session,
incoming bus mail stays queued. Attached terminal viewers see “bus message waiting:
waiting on a question” through the existing delivery notice. An answer, decline,
cancellation or native resolution wakes that session’s delivery loop. The loop
checks for remaining requests and resumes normal delivery once they have settled.

## Headed composer delivery (T-539)

Bus turns and operator prompts on headed raw-PTY and tmux terminals (Claude and Antigravity)
share one composer driver. It pastes and presses Enter as soon as the composer shows the paste,
inline or as the TUI's collapsed `[Pasted text #N ...]` placeholder for it. There is no wait for
idle, no whole-screen redraw fingerprint and no wait for the expansion hint to clear. While our
paste is still in the composer and nothing confirms it, Enter is pressed again every 1.5
seconds, at most three more times. The text itself is written once and never replayed.

Ownership comes from what the driver did: the composer was empty before its paste and no real
keystroke has arrived since. Key-bearing attached input counts; focus, mouse and terminal
replies do not. A keystroke after the paste hands the composer to the operator: no further keys
are sent and nothing is cleared.

Delivery is confirmed when the input's ID appears in the harness's own record. Bus turns
carry `id="m_…"` on each native `<nexus>` message, including headed human DMs. Native bus rendering puts
the first envelope's ID early on the first line for terminals that preview only that line.
For a Lens `harness.prompt`, Core appends one line, `[nexus:<command_id>]`, to the
native input using the globally unique daemon command row identity (while public events and
receipts continue to carry the caller's `clientMessageId`). The ID uses RFC 3986 percent encoding
of UTF-8 bytes, with uppercase hex and unescaped ASCII letters, digits, `-`, `_`, `.` and `~`.
The tag uses ASCII only. Lens's canonical input event retains the authored prompt. Slash commands
run through their native command path without the tag.

| Harness | Delivery evidence |
| --- | --- |
| Claude | `UserPromptSubmit` hook, a transcript `user` row, or a `queued_command` prompt attachment |
| Antigravity | `PreInvocation` input or a transcript `USER_INPUT` row. A digest-only hook requires the transcript for a tagged input |
| Codex | App-server `userMessage` record |
| OpenCode | Persisted native text part posted by the plugin to `/accepted` |
| Hermes | `processing_started` payload from the subscribed adapter |
| Headless ACP | The submitted prompt and the existing first-model-event receipt |

An input record can contain several pending IDs. Each matching input settles once,
including when a human appended text. Input IDs never match by prefix or prompt body.
Untagged compatibility calls keep their native receipt handling. Claude's local slash
commands can use its `<command-name>` and `<command-args>` transcript record.

Claude and Antigravity report native queue admission when a new queue row above the
composer shows the ID. If the preview omits the ID, at least 12 non-whitespace
characters from the start of exactly one pending input can establish queue admission.
This also applies to previews beginning with `<nexus-batch>`. An ambiguous prefix
or a collapsed placeholder leaves Lens at written while the daemon waits for the
submit record. Codex can acknowledge queue admission through `turn/steer`, with the
native message supplying the delivery receipt.
`send_now` sends the queue entry the harness currently offers for immediate submission.

An open question or permission request holds the write or Enter, including Claude's
model confirmation. Operator prompts take the lane ahead of bus input that has yet to
paste. Retained queue receipts wait independently of the ordinary completion timeout.
If the settle window closes without a receipt, Nexus warns and writes an audit row in
the identity database's `daemon_state` table. Keys begin with `delivery_unknown:` and
the value contains the message ID, session, harness, and reason. Lens keeps the latest
written or queued state without an error event. Unknown deliveries never enter the
dead-letter queue and never replay.

After a terminal output gap, the daemon discards its cached screen and recovers through the
ordered PTY byte stream (both raw PTYs and `tmux`, whose `pipe-pane` relays raw pane bytes
without taking an unsynchronized snapshot cut). Bordered-composer bindings (`Claude`,
`Antigravity`) run a two-phase width epoch: Phase 1 resizes to a distinct nudge width and waits
to witness a full-width composer redraw at that nudge width (rejecting delayed pre-nudge
same-size frames), and Phase 2 restores the target width and restores coherence only upon a
visible-grid full-screen clear on the active buffer (`CSI 2 J` or `ESC c`, revoked on any
alternate-screen buffer switch `?47`/`?1047`/`?1049`—never `CSI 0 J`, scrollback-only `CSI 3 J`,
or alt-screen switches) followed by a completed frame bracket (`CSI ? 2026 h` .. `CSI ? 2026 l`
synchronized update or matched DECTCEM cursor hide/show `CSI ? 25 l` .. `CSI ? 25 h`, as used
under `tmux` when mode 2026 is not advertised) showing a closed full-width composer. Non-composer
bindings
(such as OpenCode, Codex TUI viewers, or generic shells) recover on settled non-empty output
outside a synchronized update. While proof is absent, snapshots and composer writes remain
unavailable (`FullWidthComposer` bindings fail closed during sign-in/approval dialogs without
composer chrome until composer chrome returns; separate read-only viewer recovery for dialogs
without composer chrome is tracked independently) and recovery retries with backoff. A paste
awaiting its first Enter stays held until the driver can read the composer.

Antigravity can paint a permission-rule startup warning on the same row as its top composer
border. The driver accepts that shared row and requires both borders and a cursor inside the
composer before pasting or pressing Enter. A permission or selection dialog can still take the
keyboard and hold the paste.

The legacy idle-turn `send_turn` path (`/compact` through the transport) keeps the earlier
driver. The owned-paste recovery journal is no longer reached by bus delivery.

Targeted screen replays are derived from sanitized AGY 1.5.18 captures; derived adversarial
screens do not establish native submission. The opt-in real Claude TUI fixture uses `--bare`,
a fresh home and a synthetic loopback provider, with a dropped first Enter. It tests native
composer behavior and the exact outgoing API input, not operator authentication or paid model
behavior. Production hook correlation and durable claim/notification behavior have separate
controls. No AGY authenticated session is started by that fixture.


## Wrapped headed footers and pre-entry retries (T-632)

AGY's painted mode hint is matched against the composer rules and the first
shortcuts-footer row, even when status text soft-wraps below it. A matching
foreground is still required; real typed text and unknown hints remain drafts.

A failed bounded clear skips draft recovery only when no terminal write callback
was entered and the exact original remains readable. A coherent VT mirror can
still predate a destructive key's delayed repaint; accepted writes and write errors
therefore keep restoration or explicit local draft recovery. Failed clearing never
pastes the pending message or sends Enter. Newer human input is never overwritten.
Repeated non-setup pre-entry holds still use 50/100/200/400/800/1600/3200
milliseconds then a 5-second cap, preserving the original command identity.
