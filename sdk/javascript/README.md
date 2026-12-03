# Nexus JavaScript SDK (local development)

Node.js 20+. This private, repository-local package is not a published stable
release. It provides existing HTTP configuration conveniences and a separate owned
duplex connection to the Gateway. Neither opens a second provider connection.

## Owned live primary channel

```js
const client = new Client(gatewayUrl, bearerToken);
try {
  const channel = await client.agents.bind(agentId, expectedSessionId).acp.connect({
    async onPermission(request, { signal }) {
      // Ask the operator or an explicitly configured policy. Never choose an option by position.
      const optionId = await askOperator(request.value.params.options, signal);
      return optionId === undefined
        ? { outcome: { outcome: 'cancelled' } }
        : { outcome: { outcome: 'selected', optionId } };
    },
  });
  await channel.initialize(); // Explicit: connect itself only opens the authenticated WebSocket.
  const session = channel.attachExisting(); // Local view: already attached primary, no RPC.
  // Drain updates concurrently with prompt waits; this is raw ACP, not normalized SSE/history.
  const updates = (async () => {
    for await (const frame of channel.updates()) renderUpdate(frame.value);
  })();
  try {
    const result = await session.prompt([{ type: 'text', text: 'Inspect the project' }]);
    console.log(result.stopReason); // Actual native result, not terminal echo or a synthetic ACK.
  } finally {
    await channel.close();
    await updates.catch(() => {}); // Close rejects a pending receive; no reconnect/replay.
  }
} finally {
  await client.close();
}
```

This is a **partial current-native-primary profile**, not full F1 or ACP lifecycle
certification. It offers actual `initialize`, `session/prompt` and `session/cancel`.
`attachExisting()` does not send an invented attach method, create/load a conversation,
start an agent or upgrade captured native capabilities. Images require actual native
support; no text substitute is produced. New/load/authentication/resource lifecycle
helpers are deliberately absent. Explicit client capabilities do not upgrade the
already-running native connection. There is no token bootstrap or unattended allow policy.

### Nexus session extensions

The primary view also has typed calls for the `_nexus/session/*` extensions. Each call is one
request, never retried, with the conversation pinned to `primary`:

```js
import { nexusExtensions, nexusSessionEvent, NEXUS_SESSION_METHODS } from '@egregore/nexus-sdk';

const offered = nexusExtensions(await channel.initialize());   // [] when none are advertised
const session = channel.attachExisting();
const pushed = await session.sendQueuedNow();                  // { outcome: 'sent' } | { outcome: 'not_sent', reason }
if (offered.includes(NEXUS_SESSION_METHODS.backgroundTask)) await session.backgroundTask();
const queue = await session.queueSnapshot();                   // Core's durable queue; numbers stay JsonNumber
await session.queueMutate({ action: 'edit', clientMutationId: 'm-1', commandId, expectedRevision: 4, text: 'new text' });

for await (const frame of channel.updates()) {
  const fact = nexusSessionEvent(frame);                        // undefined for session/update and anything else
  if (fact?.type === 'reception') console.log(fact.stage, fact.admission);
  if (fact?.type === 'request_settled') console.log(fact.requestId, fact.state, fact.resolvedBy);
}
```

`sendQueuedNow` and `backgroundTask` exist only on headed terminal bindings that advertise
them; calling an unadvertised or refused method rejects with the peer's own `AcpRemoteError`
(`-32601` unsupported, `-32000` with `data.reason` when the outcome is not confirmed). A queue
revision conflict is also `-32000`, carries the conflict body in `error.data`, and leaves the
channel open. `queueMutate` accepts `cancel`, `edit`, `reorder` and `redirect_now`; an unknown
action or field, or an empty `clientMutationId`, throws `TypeError` before anything is sent.
A result or fact with the wrong shape throws `AcpProtocolError` rather than being guessed at.
Reception facts carry the JSON-RPC id of their `session/prompt` as `requestId`.

The separate explicit `connect({ intent: 'initial-launch-authentication' })` option selects
only a server-trusted retained authentication-required initial launch. Omission preserves
the primary path; invalid values fail before socket creation. `channel.intent` is read-only,
and `attachExisting()` refuses locally with zero sends on that bootstrap channel. Initialize,
inspect eligible offered native authentication methods, and explicitly use
`channel.request('authenticate', nativeParams)`. Only after native success, explicitly call
`channel.request('_nexus/resume_initial_launch', {})`. Public completion is
`{ nativeSessionCreated: true, agentPromoted: true }`; reconnect with a fresh ordinary channel
afterward. There is no automatic authentication, creation, retry or handle upgrade. This
does not enable native authentication through the existing primary channel. See the
[server authority and lifecycle limits](../../docs/rest-api.md#explicit-initial-launch-authentication-isolated-branch).

With capabilities omitted, `initialize()` opts this public scope into boolean config
entries using `session.configOptions.boolean: {}`. Explicit capabilities (including
empty/nested-null opt-outs) are not augmented. This does not renegotiate native
capabilities. The scope's first accepted boolean opt-in is fixed: changing it needs a
new channel. Unopted peers cannot perform a mutation that predictably returns boolean
config; an unsolicited full boolean config update closes visibly rather than being filtered.
HTTP `setConfigOption(id, value)` accepts a string ID or a real boolean; only booleans
send `type: "boolean"`, and Core still requires the actually offered native option.

The custom WebSocket route is `/api/v1/agents/{agentId}/acp?expectedSessionId={sessionId}`,
using bearer handshake headers and `nexus-acp-v1`. It is not a standardized ACP WebSocket
binding. Cookies, URL credentials, redirects, compression and proxy agents are not used.
The SDK owns an exact `ws` **8.22.0** dependency (MIT; see its installed LICENSE), not
Gateway's dependency. The SDK runtime floor remains Node 20; the dependency supports
Node >=10. Node-only, not a browser bundle.

`requestRaw(raw, {signal})` returns an immutable `{raw, value, kind, idKey}` envelope,
including native error envelopes. `notifyRaw` accepts notifications only and resolves at
local write completion, not native admission. `request(method, params)` generates a string
ID and returns the native result; native errors throw sanitized `AcpRemoteError` with
explicit `response`, `remoteMessage`, `hasData` and lossless `data` access. Ordinary error
inspection does not print native bodies. Never log explicit raw/payload access blindly.

Raw JSON is authoritative. Every decoded number, including metadata, is `JsonNumber` with
its original `.raw` token. `.asSafeInteger()` is the only numeric conversion; it rejects
non-integral/out-of-safe-range values. Implicit conversion and `JSON.stringify` of a
numeric wrapper throw. Use `stringifyAcpJson` with explicit `new JsonNumber('1e400')` for
non-safe-integer numeric inputs; ordinary Number inputs must be safe integers. Decoded
objects have frozen null prototypes, including ordinary `__proto__` keys. Admission
rejects decoded duplicate keys, invalid UTF-8/BOM/surrogates, JSON batches, invalid
envelopes, depth over 128 and more than 262144 JSON values. IDs compare exact integer
values within signed 64-bit bounds, so `1`, `1e0` and `1.0` collide without Number rounding.

`updates()` has one live consumer and one pending receive. Queued and currently yielded
updates retain their admission lease until the next `next()` or `return()` (or close).
Drain it concurrently; overflow closes visibly instead of dropping events. Callbacks
run independently of prompt waits. `registerCallback(method, handler)` returns an
unregister function; each handler receives `(rawAndLosslessRequest, {signal})` and returns
one result. No handler means method-not-found, except permission requests explicitly
return cancelled. Invalid/unoffered selections and permission handler failures cancel,
never autoapprove. Callback replies are exact-ID, one-shot and cannot be replayed.

Limits are 16 MiB per frame, 32 MiB of SDK-retained **encoded** admission per direction,
16 retained frames, eight pending requests and eight live callbacks. Active writes,
pending request originals and callback tickets stay charged. Ordinary traffic leaves
one full frame's bytes and two frame slots reserved for callbacks/cancel. `ws` may assemble
one additional frame (bounded to 16 MiB, 1024 fragments/chunks) before SDK admission.
Decoded structures, runtime/TLS buffers and caller-retained copies are not an RSS bound.
WebSocket pong staging is separately capped at 16 control frames of at most 125 payload
bytes each; overload closes rather than growing an automatic pong queue behind a stalled write.

The opening deadline defaults to ten seconds; there is no prompt-wide timeout. A request
abort rejects its local wait, but an already-emitted request keeps its ID/admission slot
until the actual response or channel close. No automatic native cancel occurs. Explicit
`session.cancel()` writes a notification; only the native result can confirm cancellation.
Aborting queued, unsent work removes it; aborting an emitted write may leave an unknown
outcome. No reconnect, retry, resubmit or mutation replay is performed.

`close()` fences synchronously, aborts handler signals, settles owned waits and joins
SDK-owned writer/callback-dispatch tasks and socket closure. It never sends native cancel
or kills the agent. JavaScript cannot stop foreign handler code: noncooperating promises
are detached only at channel close, their late rejection is consumed and late writes are
fenced. Live slots are not reused while a handler remains pending. This is not a claim
that foreign code or native work was cancelled/joined. `closed` and `close()` resolve
without rejection, so ignored close results cannot create unhandled rejections.

## Messaging

`client.messaging` makes typed bus calls through the Gateway's `/api/v1` REST routes, the
same calls as the Python SDK's `Messaging`:

```js
const bus = client.messaging;
const { messageId } = await bus.post('design', 'hello', { mention: ['ben'], idempotencyKey: 'k1' });
await bus.dm('ben', 'hi');                       // also dmById(agentId), publish(topic), reply(body)
const page = await bus.threadHistory('design', { limit: 50 });
const next = await bus.threadHistory('design', { after: cursor, waitMs: 30_000 }); // long poll
const roster = await bus.threadMembers('design'); // { threadId, name, members }
const online = await bus.members();               // { includeOffline: true } for everyone
```

Also `read`, `dmHistory`, `threads`, `createThread`, `addMember`, `removeMember`, `join`,
`leave` and `whoami`. Every call takes `{signal}` and is one request, never retried.
Bad arguments throw `TypeError` before anything is sent (`before` and `after` are
exclusive; `afterRowid` and `waitMs` need `after`; `waitMs` is 0 to 30000; cursors may be
a number, a `bigint` or a string). `afterRowid` and `waitMs` are passed through as given;
a Gateway read path that does not support one ignores it. A non-2xx
reply throws `GatewayError` with `statusCode`; a reply of the wrong shape, over 8 MiB, not
UTF-8 or with duplicate JSON keys throws `ProtocolError`. A call that misses its 35 s
deadline or cannot reach the Gateway throws `TransportError`: a send may still have been
accepted, so pass `idempotencyKey` before retrying one. `client.close()` aborts calls in
flight. Wire cases shared with the Python SDK live in `../fixtures/messaging.v1.json`.

## Existing HTTP configuration interface

```js
import { Client } from '@egregore/nexus-sdk';

const client = new Client(gatewayUrl, bearerToken);
try {
  const acp = client.sessions.bind(agentId, sessionId).acp;
  const state = await acp.state();
  if (state.methods.includes('session/set_config_option')) {
    const result = await acp.setConfigOption(configId, valueId);
    // Use the complete returned configOptions, not just the selected option.
  }
} finally {
  client.close();
}
```

`state()` preserves pinned ACP initialize capabilities/auth metadata and native
session JSON, grouped choices, optional
categories, order, current values and metadata. `models()` projects model-category
options while retaining generic configOptions; configuration does not establish
the model used for an actual response. `setMode(modeId)` uses a native offered
mode; `cancel()` is an ACP notification. Each operation accepts `{signal}`.

Read access requires `agent:read`; mutations require `agent:configure` and
exact-session control authority. Headed backends may advertise no native
configuration support. No catalog is fabricated. Legacy native model lists are
read-only; `session/set_model` is not offered.

`initialize()` negotiates a bound, `configOnly` façade. This is not a full external
ACP connection: new/load/prompt, authentication, permission, filesystem and
terminal roundtrips are outside this slice. Tokens are supplied by the caller;
there is no credential bootstrap, alternate agent, prompt-modelSelection field,
or mutation replay.

These legacy HTTP conveniences retain ordinary JavaScript JSON values; use the duplex
raw/lossless interface when exact arbitrary numeric tokens are required.

HTTP uses bearer headers, rejects redirects and cookies, verifies exact binding,
and caps replies at 8 MiB. `AcpError` retains native code/data; `GatewayError`
provides statusCode. Timeouts/aborts can leave mutation outcomes unknown. Query
the current state rather than automatically replaying a setter. `close()` aborts
owned requests and prevents new requests; callers should await their outstanding
promises for completion.

Awaiting `client.close()` joins owned duplex channels; HTTP abort ownership remains
compatible and callers should await their outstanding HTTP promises. Borrowed fetch
implementations are never closed.

Run `npm test` in this directory. Tests use disposable local HTTP/WebSocket servers
without provider credentials or a running Nexus installation. Shared raw vectors live
in `../fixtures/acp-duplex.v1.json`; they are synthetic transport evidence only.
