# Busy input delivery (T-543)

## Authority and actions

Clients submit immediately to Nexus. A client queue strip projects Nexus command
state or harness queue evidence; it must not postpone submission based on UI busy
state. A command being accepted, a background delivery being retained, native queue
admission, native user-input recording, and model consumption are different facts.
In particular the legacy `nativeQueued` receipt can also describe a retained
composer delivery: it is not conclusive evidence of a native queue row.

Ordinary mail never calls an interrupt, sends Escape, or invokes session/cancel.
The dispatch decision has no interrupt-and-send action. Both native composer queue
and non-cancelling native steer use the ordinary queue port, never the explicit
operator steer port, so a backend rebind cannot turn ordinary mail into cancellation.
PTY scheduling advertises no interrupt capability; explicit operator controls remain
separate from that scheduling probe.
Each adapter declares `BusyInputBehavior`; the scheduler must not infer that
behavior from another harness, the presence of a terminal, or an interrupt API.
A readable main composer remains eligible while the main turn or children work.
Ownership, human typing, draft preservation, questions and composer readiness still
fence native writes. An actual subagent transcript/details view remains deferred,
even if its footer advertises Escape to return. Delivery never navigates that view.

Agy tray admission releases the composer lane. The bus obligation stays in
dispatch until the native acceptance receipt, and only correlated model evidence
confirms in-context delivery. A tall running-task tray can extend past the normal
12-row tail when the closed composer, timestamped task rows, divider and busy
footer are intact. Unknown screens never authorize a blind paste. Each pre-entry
retry records a reason. The fifth consecutive deferral of one head also emits a
delivery_stalled lifecycle event. Retries continue without a synthetic receipt.

Headless ACP retains ordered messages in the Nexus queue until its authoritative
main prompt boundary, draining multiple waiting bus messages as one nexus-batch.
Subagent display/count is not a delivery gate. A provider that retains a parent
prompt RPC while its main work is idle needs a native main-idle witness; an empty
screen or child count cannot manufacture protocol completion.

## Per-harness mechanism and observation gates

This table describes source routing, **not completed live qualification**. Every
live observation below is pending a separate exact-binary, target-owner and runtime
grant. Existing fixture tests establish bounded transport behavior only.

| Harness | Ordinary busy input declared in code | Explicit send now | Does interrupt kill background subagents? | Live observation / fixture |
| --- | --- | --- | --- | --- |
| Headed Claude | `ClaudeNativeHarness`: NativeComposerQueue; paste then Enter, no Escape | Its own native queued-input Ctrl+Enter/control chord; never Escape or Codex cancel semantics | Unqualified for headed native control; must observe before using an interrupt with children | Operator documentation says queued input is delivered after the current tool calls within the same turn; LIVE PENDING: busy main + child, type, receipt, child survives. Fixtures `t543_busy_headed_claude_main_composer_types_without_escape_or_turn_stop`, `subagent_view_detection` |
| Headed agy | `AntigravityNativeHarness`: independently NativeComposerQueue | Native agy queued-input key (Alt+M), not a generic session/cancel | Unqualified; must observe control and child survival independently | LIVE PENDING: busy main + child, queue row, drained PreInvocation/USER_INPUT, child survives. Fixtures `t543_busy_headed_agy_main_composer_types_without_escape_or_turn_stop`, `t539r2_agy_busy_bus_queues_natively_then_settles_on_the_drained_invocation` |
| Codex TUI | Unclassified terminal defaults NexusMainTurnQueue; no new capability inferred from app-server | Native TUI immediate-send semantics require their own observation | Unqualified | LIVE PENDING: ordinary queued typing versus explicit immediate-send, child survival; this patch does not enable a guessed TUI mechanism |
| Headed Codex app-server | Bound `CodexAppServerTransport`: NativeSteer (`turn/steer`), not TUI paste or cancellation | Native explicit interrupt may be used only under that harness's observed action semantics | Unqualified; verify separately from turn/steer | LIVE PENDING: ordinary steer echo, explicit interrupt outcome and child survival. Fixtures `app_server_steer` |
| Headless ACP Claude | `AgentService`: NexusMainTurnQueue (`session/prompt` main-turn serialization); SDK streaming-input priority exposure by the actual ACP bridge is under investigation | Queue at main-idle; do not use ordinary mail to session/cancel | Operator reported Claude ACP session/cancel killed Indigo's two subagents; qualified isolated reproduction still pending | LIVE PENDING: two queued messages batch at main-idle, no cancel; child survives |
| Headless ACP Codex | `AgentService`: NexusMainTurnQueue; not headed Codex steering | Queue at main-idle unless this exact ACP mechanism is separately proven safe | Unqualified | LIVE PENDING: main-idle drain with background child; no cancel |
| Headless ACP agy | `AgentService`: NexusMainTurnQueue; not headed agy composer queue | Queue at main-idle unless this exact ACP mechanism is separately proven safe | Unqualified | LIVE PENDING: main-idle drain with background child; no cancel |

After a restart, an adopted Codex app-server can still be running a turn with its
previous launch configuration. If reconciliation must wait for that turn, ordinary
mail remains in the existing Nexus inbox. Nexus retries after the native boundary.
If archive restoration is still unresolved for that exact server and thread, the
same unsent inbox row stays retryable; the existing restoration fence must clear
before a successor starts. Nexus waits for the native input receipt before marking
delivery. This does not retry arbitrary reconciliation failures or input that may
already have been submitted, and does not change explicit operator steer refusals.

An explicit operator Stop is a different action. Explicit send-now may interrupt
the **main** turn only according to that harness's own observed semantics. If an
interrupt destroys background agents, keep the message queued while they run and
push at main-idle (or after they finish), rather than cancelling them. Unknown
interrupt impact is not a positive safety witness. The existing explicit steer
APIs and their child-safety enforcement remain a separate qualification gate;
this change establishes no live clearance for them.

## Explicit Stop with queued input (T-963)

Stop is distinct from ordinary mail and explicit redirect. It keeps the existing wire
request and prompt acknowledgment. The adapter-specific native settlement and bounded
single-receipt continuation are specified in [Stop observation](stop-observation.md#queued-work-after-explicit-stop).
Headless ACP retains its native turn admission until terminal proof, then wakes the
existing ordered Nexus queue. A verified local operator can additionally authorize
headed Claude or agy to submit one captured owned native input after terminal proof.
Already-admitted Codex steer is never replayed. Multiple ambiguous native queue rows
and unqualified native TUI keys remain held; no universal live qualification is implied.

## Evidence requirements

For each live row retain exact loaded daemon and adapter identities, consenting
idle/working target ownership, main/child IDs, before/after native record offsets,
queue admission and drain facts, and the emitted key/RPC class. Do not retain
transcript bodies or credentials in the report. A synthetic fake cannot certify
provider behavior. No test prompt, interrupt or live service change is authorized
by this document.

## Proxy receipts

A successful transport write is a dispatch. A proxy sighting with a client message ID
confirms that ID within its session, even if an older dispatch is pending. Log any
disagreement. An anonymous sighting alone cannot confirm a particular message.

For an ordinary serialized ACP prompt, the daemon may fill a missing ID from the
oldest unconfirmed write on that session and binding. Require a matching stop epoch,
a sighting at or after submission and matching direct user text. The private proxy
field `userTextSha256` hashes UTF-8 after trimming and collapsing horizontal spaces,
tabs and NBSP per line and joining nonblank lines with LF. The fingerprint stays
out of logs and downstream events. Never search past the head for matching text.
For headed Claude an ordinary prompt is eligible only when it is the sole
unsettled candidate on that binding. Pure system-reminder blocks can accompany
one user text block. Images, tool results and additional user blocks disable
inference. Discard retired attempts and earlier binding epochs before comparing
IDs. Steers and other reorderable queues require independent identity evidence. Headed Claude also reports native receipts. Exact matches take
precedence over normalized whitespace, and an extracted image marker alone cannot
identify an attachment.

A confirmed command advances only its own attempt. Retry the guarded update after
claim settlement when a receipt arrived first. Replaying a stale queue snapshot
must not make the confirmed item editable again.
