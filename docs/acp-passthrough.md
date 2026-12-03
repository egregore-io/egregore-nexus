# Harness session streams

[← Nexus docs](README.md) · [AG-UI](agui.md) · [Architecture](architecture.md)

Nexus exposes structured harness activity without making a browser understand each harness's
native protocol. Headless ACP adapters and headed native bridges both normalize activity into the
same `agent.update` contract before it reaches the Gateway.

This is a live transport path. It is separate from durable DM, thread, topic, and notification
history.

The isolated SDK branch also has a separate [live ACP WebSocket](rest-api.md#live-acp-websocket-isolated-sdk-branch)
for an existing native-ACP primary conversation. That controller channel carries standard
JSON-RPC before the normalized activity projection; the session-event views below are not a
lossless ACP substitute. This is branch functionality, not a statement that the installed or
published Nexus build has it.

## Data path

```text
harness
  ├─ headless ACP session/update
  └─ headed native bridge
          │
          ▼
daemon boot-scoped session stream
          │ one upstream per observed session
          ▼
Gateway bounded fanout
  ├─ view=nexus    normalized Nexus events
  ├─ view=agui     converted AG-UI events
  └─ view=terminal raw terminal bytes
```

The first two views come from the same structured model activity. The Gateway converts one source
frame rather than opening a second harness connection for AG-UI consumers. The terminal view is a
different lane and is never canonical conversation text.

## Normalized Nexus view

The `nexus` view emits `agent.update` events with a session ID, update kind, and structured data.
Common update kinds include:

- accepted user input;
- assistant text and reasoning deltas;
- tool-call lifecycle updates;
- usage and metadata updates;
- turn completion.

Harness adapters may receive different native event shapes, but the public Nexus event contract is
harness-neutral. Tool calls must follow [C-TOOL v1](tool-call-contract.md).

## AG-UI view

The `agui` view converts the normalized events into AG-UI run, message, reasoning, tool, and
lifecycle frames. Conversion happens in the Gateway. It does not change daemon routing or create a
second durable transcript.

## Terminal view

The `terminal` view carries base64-encoded PTY or tmux bytes for attach-style presentation. Terminal
bytes may include prompts, redraws, progress displays, or control sequences, so they must not be
treated as model-authored message history.

## Cursors and gaps

Session cursors include the stream epoch and frame position. The Gateway keeps only a bounded
process-local replay ring for each actively observed session. A stale cursor, daemon epoch change,
or overwritten replay window produces an explicit resync/gap boundary.

Clients must:

1. retain the last accepted cursor;
2. reconnect with `after=<cursor>`;
3. treat a resync/gap as a presentation discontinuity;
4. refresh durable message history from Gateway REST when relevant;
5. never infer delivery settlement from a rendered token.

## Delivery and persistence boundaries

- The daemon persists identity, resurrection descriptors, and unsettled-delivery continuity.
- The daemon's message, presence, and session-stream working sets are boot-scoped.
- The Gateway persists product history delivered through its ordered projection contract.
- The live session fanout is bounded and ephemeral in v0.1.0.
- The WebUI connects only to the Gateway.

These boundaries let the daemon remain a lightweight transport while the Gateway owns browser and
history concerns.

## Stable ACP protocol data

`nexus-contracts::acp` provides a separate immutable, lossless stable-v1 data boundary pinned to
upstream `schema-v1.25.0`. The packaged schema and upstream Apache-2.0 license are in
`core/crates/nexus-contracts/schema/acp-v1/`; source URLs, commit, and SHA256 pins are in
`sdk/fixtures/acp-v1/provenance.json`. Executable examples and the complete stable method/update/
capability inventory are in `sdk/fixtures/acp-v1-session.json` and
`sdk/fixtures/acp-v1-capabilities.json`.

Admission rejects duplicate keys, malformed envelopes, invalid known-method payloads, and
non-v1 representation versions. Ordered content, arbitrary-precision JSON numbers, explicit null
IDs, extension data, and absent/null patches are preserved. Response admission alone cannot infer
its originating method: consumers must call `validate_response_to` before using a result.
Diagnostics and debug output exclude native content. Numeric ID equality is exact (including
equivalent integer spellings such as `-0` and `0`).
The canonical upstream schema is unmodified. A local validation-only overlay enforces its
`uint16`, `uint32`, `uint64`, `int32`, and `int64` wire widths, including nested fields and
request IDs; URI and double formats remain annotations. Arbitrary extension JSON numbers do not
inherit these field-specific bounds.
Transport forwards `raw_json()` directly and structured readers use `value()`. There is no
generic serde `Serialize` implementation: converting raw JSON back through a generic serializer
can misinterpret ordinary objects named like serde's private number/raw tokens.

The data boundary alone is schema support, not a provider capability witness.
The native engine remains on SDK 0.15.0/schema 0.14.0. Schema admission does not upgrade its native
capabilities. The legacy text prompts and config facade remain separate from the live lane below.
No v2/unstable schema, remote schema resolution or durable queue is introduced. Rust-only raw JSON contracts are deliberately
not mirrored as lossy JavaScript `number` types; future SDK bindings must preserve numeric tokens.
The new `serde_json` precision features unify across Rust workspace consumers, so contract and
native configuration regressions are required before this branch can advance.

### Owned live attachment interface

`nexus-contracts::acp_ports` declares an object-safe, runtime-independent attachment seam beside
the unchanged text-turn interface. Its target distinguishes public agent, runtime, Nexus session,
and optional ACP conversation IDs. Implementations resolve caller authority and capture the
private native address/connection owner; those native identifiers never appear in this contract.
Adapters and terminal input backends default to explicit unsupported attachment, with no launch,
text injection, or inferred capability upgrade.

An owned attachment exposes admission-only request/notification sending and ordered live receive
of requests, updates, results, and errors. Sending does not wait for a prompt's final result.
Native error envelopes remain envelopes. Local port errors can retain structured `RpcError` data;
diagnostics do not echo that data. The captured capability profile offers only its explicit
outbound method subset and describes backend limitations and declared live message-count capacity.
Schema parsing is not proof that any method is executable.

Agent-to-client requests carry internal, scope-bound one-shot tickets with exact native responder
instances. Answers validate their original method and numeric/string/null ID before consuming
the ticket. A corrected malformed answer is allowed before native admission; once the driver
answer begins, error or future cancellation never re-arms the ticket. Tickets are not new ACP
wire fields, native context IDs, or durable jobs.

`revoke` and Drop synchronously revoke only the attachment, including cloned senders and tickets.
They do not send `session/cancel` or kill a runtime. Consuming async `close` additionally awaits the
driver's attachment-owned close/join; Drop alone cannot claim that join completed. The wrappers
enforce direction, declared outbound support, ticket scope/consumption, and revocation. Drivers
must still provide owner fencing, actual bounded buffering, wake-on-revoke, admission/revoke race
settlement, and exact request responder ownership. Overflow fails closed with a visible transport failure;
there is no durable queue, retry, replay, or second client in this interface slice. Contract
doubles witness these wrapper boundaries only, not native execution.
The message-count declaration does not certify aggregate byte bounds, SDK queue admission,
in-flight native work, or native owner/cancel races. Those remain native/channel implementation
responsibilities. Pending-future contract tests verify close waits for its driver join and revoke
wakes its receiver, not that any native runtime task has been joined or cancelled.

### Native primary attachment

The headless `AcpEngine` and native spawn-spec, Claude, Codex, Hermes and OpenCode adapters implement the live
seam for an already-open primary conversation. The public conversation alias is `primary`; the
native context and connection-owned sidecars remain private. `Agent` checks the authoritative
agent/runtime identity and the captured adapter binding again after attachment creation. Current
headless entries use the same active runtime/Nexus-session key. This service is a trusted-kernel
seam: caller/channel ACL must be established before entry, never from project labels.

The default partial backend offers `initialize`, `session/prompt`, and `session/cancel`.
Initialize returns the actual launch snapshot with its public request ID restored and unsupported
load/session/MCP lifecycle capabilities filtered, without sending another native initialize.
Attachment requires that captured native negotiation actually selected protocol version 1;
a different native version is not relabeled as a v1 backend.
Native auth metadata and negotiated prompt-content capabilities remain captured; authentication,
load/list/fork/resume and resource execution are not offered through this lane.
The existing primary context additionally offers `session/set_config_option` for actual native
select or negotiated boolean options and `session/set_mode` for actual native modes, when present in its state. Native
full config responses and config/mode updates refresh the shared configuration snapshot in receive
order. Boolean values remain booleans, never select strings. New native connections advertise
`clientCapabilities.session.configOptions.boolean: {}` only through the implemented bootstrap
path; an already-initialized connection without that opt-in is not upgraded.
Public clients separately opt in with the same capability in their first cached `initialize`.
Omission or nested null means unsupported, and later initialize calls cannot change that scope's
boolean contract. Predictably boolean-bearing full config setters and restricted `session/new`
require public opt-in before native effects. An unexpected full boolean config result/update
closes an unopted scope visibly; it is not filtered or rolled back. Unrelated extension fields
are not interpreted as configuration. The HTTP configuration facade retains full native state.
A successful mode setter response alone does not establish the current mode: that comes from
native state/update evidence. Setters do not acquire the prompt-turn lock or replay after an
ambiguous transport failure. Secondary contexts do not offer these setters.
An explicitly granted, restricted `session/new` increment is described below; it is not enabled
by default or by any public request field.
The unfiltered native initialize snapshot remains available to the existing configuration facade.
Image/audio/embedded-resource prompts require the corresponding actual native launch capability;
successful schema parsing alone cannot enable them. This prompt-content admission does not
upgrade the native SDK version or enable additional media capabilities.

A private stdio bridge safely decodes JSON before constructing SDK envelopes. One SDK connection
continues driving legacy text/config operations. Exact request IDs and known `sessionId` fields
are translated at the boundary; arbitrary content, metadata and raw JSON value tokens are not
globally rewritten. Ordered updates, stable variants newer than the SDK, extension notifications,
actual stop reasons and error-data absence/null survive the raw lane. Native client requests are
claimed before typed permission auto-approval and carry one exact responder instance. Replies
and cancel do not wait behind a prompt drain. Prompts share the native text-turn lock and refuse
overlap. Malformed/future updates, foreign roots, EOF, uncertain writes and bounded overload are
visible sanitized failures, not fabricated successful replies. Legacy native payload shapes can
retain their existing typed handling, but are never admitted as valid stable public messages.

Default public ingress is 16 MiB/frame, 32 MiB queued encoded bytes and eight in-flight requests;
receive is 64 messages/32 MiB encoded bytes. Control answers/cancel have two reserved slots and
one public frame's bytes reserved inside the aggregate budgets. Native transport defaults are
64 MiB/frame, 128 MiB charged encoded bytes and 32 in-flight requests. These native limits also
apply to legacy SDK traffic and are new explicit refusal boundaries; a hermetic 17 MiB legacy
native-output witness guards against applying the smaller public ingress ceiling globally.
`AcpEngine::with_bridge_limits` configures the limits before launch and rejects invalid/Tokio-
oversized capacities. The aggregate charges encoded frames and conservative structured copies;
it is not an allocator/RSS ceiling and may reject below the individual frame maximum. Parsing
depth remains independently bounded by the JSON parser. Native writes have a five-second
transport deadline; partial/uncertain outcomes close the connection, never replay.

SDK input is dispatch-gated, including a private local barrier after responses whose abandoned
SDK waiter might never reach a handler. The barrier is never native/public wire data or recovery
state. Sidecars are connection-owned, bounded and discarded at disconnect. SDK raw debug/trace
logging is muted across actor future polls, synchronous sends/responders and spawned result
drains; protocol failures do not format native bodies.

Typed legacy requests, cancel notifications, permission replies and unsupported-callback replies
reserve encoded bytes and request/control slots before SDK enqueue, under the same emission
fence as public frames. Control slots are shared across both lanes. Unsupported callback reply
overload fails the native connection explicitly; it cannot fall through to an uncharged SDK
default reply. Session-bound extension notifications and stable updates unknown to the older
SDK are definitively claimed after raw observation, preventing SDK retry-backlog retention.
Known typed updates still reach the existing legacy projection in order.
Public submissions charge the rewritten native root and the pinned SDK's full UUID request-ID
width before enqueue, not the shorter public alias/ID.
Public originals retained by pending turns are charged separately, including long public IDs
that shrink during native translation. Callback receive reservations account
for both native and public originals and remain shared with the exact ticket owner after dequeue,
answer or revocation until its retained payloads are dropped. Caller-created copies outside the
transport are not an allocator/RSS guarantee.

Revocation fences cloned senders/tickets and wakes receive. Async close joins attachment writes,
including a genuinely pending native write, but not the already-emitted prompt's connection-owned
drain. Those drains remain bounded by native request/turn ownership until real completion or
disconnect and the existing configured turn-result deadline (600 seconds by default,
`NEXUS_ACP_TURN_TIMEOUT_SECS`). A late client request after closure is never handed back to typed
auto-approval or transferred to a replacement attachment: its original public turn owns the
callback. Without that original live responder, the native turn remains explicitly busy/unsettled,
not healthy next-turn availability. Deadline expiry is an outcome-unknown native availability
failure, never a fabricated provider result. Neither close nor Drop sends cancel or kills the runtime; explicit native transport
failure retains the engine's existing teardown behavior. Disposable native-peer tests establish
this primary bridge only, not real-provider execution. Separate disposable Core/Gateway tests
exercise the public channel; they do not establish real-provider, headed or SDK-client coverage.

### Restricted same-process conversation creation

On this isolated branch, the trusted daemon setting
`NEXUS_ACP_SESSION_CREATION=restricted-workspace` permits a fresh native binding to offer
`session/new`. Unset or `deny` keeps it unsupported; invalid values fail daemon startup.
This policy must be selected before the binding is created. Attaching later does not upgrade
an existing connection, and a client cannot enable it through initialize/open parameters.

The request must use the binding's captured canonical absolute workspace, `mcpServers: []`,
no additional workspace roots and no nonempty metadata or other expansion fields. Creation
uses the existing native process; it does not invoke Nexus's primary-session settings/MCP
builders. Existing process capabilities, workspace settings and user hooks may still execute.
This is explicit workspace-bootstrap authority, not an execution sandbox or a promise of
credential-free/inert initialization. Gateway separately requires current `agent:attach` in
addition to controller read/send/configure authority.

The result has an opaque channel-local conversation ID. Use it for subsequent prompt/cancel
and match it on updates/callbacks; it is not the Nexus runtime ID or a private native context ID.
Secondary contexts do not enter the primary transcript, configuration/model state or recording.
There is one creation attempt per channel, one pending creation per native connection, and
eight lifetime attempts per connection. Closing a channel or a failed/uncertain operation does
not refill that budget. Creation has no new result deadline, implicit retry or cancellation.

These aliases are ephemeral: a replacement channel cannot adopt an old or late-created context.
No load/list/resume/delete, durable addressability or secondary history is supplied by this
increment. Native fake-peer/Core tests verify same-process routing and primary isolation;
they do not qualify a real provider's workspace bootstrap. The separate first local stage
may still run an older primary-only Core; source support is not installed support.

## Live ACP controller endpoint

```text
GET /api/v1/agents/<agent-id>/acp?expectedSessionId=<nexus-session-id>
```

This is a custom WebSocket transport, not an SSE stream or a standardized ACP WebSocket binding.
The default native-primary profile offers `initialize`, `session/prompt` and `session/cancel`;
its public conversation alias is `primary`. Attachment does not create a conversation, launch a
replacement agent or upgrade native capabilities. Headed control, non-owning read-only access and
full native lifecycle are not supplied by this initial profile.
The separately granted restricted creation profile above adds only ephemeral same-process
`session/new`, not a replacement agent or complete lifecycle support.

See [Live ACP WebSocket](rest-api.md#live-acp-websocket-isolated-sdk-branch) for exact binding,
authentication/CSRF, byte limits, callback ownership and disconnect semantics. In particular,
disconnect does not replay a prompt or callback answer. An already-emitted operation may have an
unknown outcome; closing this transport does not cancel that operation or kill its agent.

## Session-event endpoints

Use the Gateway session-events endpoint:

```text
GET /api/v1/agent-sessions/<session-id>/events?view=nexus
GET /api/v1/agent-sessions/<session-id>/events?view=agui
GET /api/v1/agent-sessions/<session-id>/events?view=terminal
```

All three are Server-Sent Event streams. Add `after=<cursor>` to resume within the bounded replay
window.
