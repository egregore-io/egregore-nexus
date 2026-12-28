# Nexus JavaScript SDK (local development)

Node.js 20+. This private, repository-local package is not a published stable
release. It provides existing HTTP configuration conveniences and a separate owned
duplex connection to the Gateway. Neither opens a second provider connection.

## Consumer bus

The Gateway admits opaque bytes, not proof of processing. Calls are not retried.
Use a stable idempotency key when retrying a send, and make acceptance idempotent:
an expired lease can be delivered again.

```js
const { bus } = client;
await bus.register('worker', { ttlMs: 1_800_000 });
await bus.send('worker', Uint8Array.of(255, 0), { idempotencyKey: 'job-42' });
const { deliveries } = await bus.receive('worker', { leaseMs: 30_000 });
for (const row of deliveries) {
  await accept(Buffer.from(row.payload, 'base64')); // application-defined
  await bus.ack('worker', { ids: [row.id] });
}
```

Use `worker@east` for a linked destination. Release a lease with
`nack('worker', [deliveryId])`. Create channels with `create(channel, 'normal')`
or `create(channel, 'ephemeral')`; use `subscribe(name, channel)` for fan-out and
`publish(channel, payload, { key: 'sensor' })` for a keyed value. Read current
status with `receive(undefined, { channel: 'sys.agent.status' })`. Ephemeral values
need no ACK. Use `dlq(name, 'list', { limit: 20 })`, `dlq(name, 'peek', { ids: [id] })`
or `dlq(name, action, { ids: [id] })` for `requeue`, `discard` or `expire`.
Only an explicit `{ all: true }` selects the entire dead-letter queue for mutation.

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

## Identities and routes

```js
const found = await client.identities.resolve('review');   // or 'review@desk', or {id, node}
if (found.status === 'found') await client.send(found.route, 'hello', { idempotencyKey: 'k1' });
if (found.status === 'ambiguous') choose(found.choices); // never guessed

const operator = await client.identities.operator();     // the owner of this computer
const me = await client.identities.whoAmI();             // as Nexus has verified it
for await (const route of client.identities) show(route); // or list({ kind, node })

const { argv } = await client.sendCommand(operator, { forAgent: review });
```

A route is plain JSON: `id`, `kind`, `name` and `node` are for display. Store it whole and pass it
back; `send` goes by ID and looks no name up again. `resolve` and `list` also search what linked
computers share, and `notChecked` names the ones that could not answer. `operator()` and `whoAmI()`
throw `IdentityError` with a `code` when there is no single identity.

`sendCommand` gives the command an agent runs later to send its own message to the route, with the
text on stdin. It carries no sender and no credential, and no argument needs quoting in sh, cmd or
PowerShell. For an agent on a linked computer it throws `IdentityError` with the code `unsupported`.

An application with its own Gateway connection needs no `Client`:

```js
import { bindIdentities } from '@egregore/nexus-sdk/identities';
const { identities, send, sendCommand } = bindIdentities(request);
```

`request(method, path, {query, body, signal})` sends one authenticated request to
`<gateway>/api/v1<path>` and resolves to parsed JSON. For an error answer it rejects with an error
whose `code` is the Gateway's `error.code`.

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
flight. Wire cases shared with the Python SDK live in `../fixtures/messaging.json`.

## Agents

`client.agents` is the harness side through the Gateway's `/api/v1` REST routes, the same
calls as the Python SDK's `Agents`:

**Token scopes.** Reads need `agent:read`. `launch` needs `agent:launch`, and `stop`, `restart`,
`resume` and `lifecycleStatus` need `agent:lifecycle`; without them the Gateway answers 403.

**A failed launch may still have started the agent.** On Nexus 3cd4b54e the Gateway waits
10 seconds for the daemon, and a headless launch can take longer. It then answers 503 even
though the agent goes on to start. Treat a `launch` 503 as "outcome unknown" and check with
`get(name)` before launching again.

```js
const agents = client.agents;
const shown = await agents.get('a_ben');                     // { agent, runtimes }; id or name
const rows = await agents.runtimes({ agentId: 'a_ben' });    // { agentId, runtimes }; includeStopped: true for all
const fleet = await agents.runtimes();                       // { runtimes } across every visible agent
const { sessionId } = await agents.launch('claude', { name: 'worker-1', cwd: '/work/repo', headless: true,
  initialPrompt: 'Read the plan.', autoReply: 'humans' });
const { agent: worker } = await agents.get('worker-1');      // the new worker's own agent id
const receipt = await agents.restart(worker.agentId, sessionId, { idempotencyKey: 'restart-1' });
const status = await agents.lifecycleStatus(worker.agentId, receipt.commandId, sessionId);
```

`stop`, `restart` and `resume` queue one durable command and return its receipt
(`commandId`, `status`, `createdAt`, `revision`, `seq`, `sessionId`); the Gateway allows them
for operators only. `lifecycleStatus` returns `commandId`, `agentId`, `sessionId`, `action`,
`revision` and `phase` (`queued`, `stopping`, `resuming`, `stopped`, `resumed`, `failed`,
`cancelled` or `unknown`), plus a typed `reason` when a failure has one. `autoReply` is
`'off'`, `'humans'` or `'all'`; omitted launch fields take the Gateway's defaults. The
owner-operator `launchConfig` is not exposed and throws `TypeError` if passed.

Prompting, cancelling and permissions are ACP, not REST. Both helpers reuse the existing
ACP surfaces on the same client: `agents.config(agentId, sessionId)` is the `SessionAcp`
described below (`state`, `models`, `setConfigOption`, `setMode`, `cancel`), and
`await agents.acp(agentId, sessionId, options)` is the owned live channel above (the same as
`agents.bind(agentId, sessionId).acp.connect(options)`, which is unchanged).

Every REST call takes `{signal}` and is one request, never retried. Bad arguments throw
`TypeError` before anything is sent: ids are nonempty bounded strings without controls, and
session ids, command ids and `idempotencyKey` follow the Gateway's exact-id rule (1 to 256
characters, not `.` or `..`, no whitespace, slashes or controls). Errors are the same as
Messaging: `GatewayError` with `statusCode` for non-2xx, `ProtocolError` for a wrong shape,
over 8 MiB, not UTF-8 or duplicate keys, and `TransportError` for a missed 35 s deadline or
an unreachable Gateway, after which a lifecycle command may still have been accepted.
`client.close()` aborts calls in flight. Wire cases shared with the Python SDK live in
`../fixtures/agents.json`.

## MCP tools

`client.mcp` calls MCP tools through the Gateway and publishes tools of your own. Identity
always comes from the bearer token: the Gateway resolves it to your verified Principal, never
from tool arguments.

```js
for (const tool of await client.mcp.tools()) console.log(tool.name); // every tool you may LIST
const result = await client.mcp.call('notes__search', { q: 'lease' }, { idempotencyKey: 'k1' });
if (result.isError) console.log('tool failed or was not allowed:', result.content);
```

`call()` resolves the MCP `CallToolResult`. A tool that ran and failed has `isError: true`; a
call the Gateway or hub refuses (unknown tool, bad arguments, provider offline, timeout)
throws `McpError` with `code`, `remoteMessage` and `data`. Replies are decoded as strictly as
Messaging (8 MiB, UTF-8, no BOM, no duplicate keys, else `ProtocolError`). Nothing is
retried: pass `idempotencyKey` before retrying a call that timed out.

Providing tools:

```js
const stop = new AbortController();
client.mcp.tool('search', { description: 'Search notes by text.', inputSchema: { type: 'object' } }, async (args, ctx) => {
  // ctx.caller is the hub-verified caller; pass ctx.signal on to anything that can be aborted.
  return { hits: await find(args.q, { signal: ctx.signal }) };
});
await client.mcp.serve('notes', { signal: stop.signal, concurrency: 8 }); // callers see notes__search
```

A handler returns a string, a plain object (structured content plus its JSON text), an
MCP-shaped `{content: [...]}` result, `null`/`undefined` or other JSON; a throw becomes an
`isError` result carrying only its message. An invocation without a caller object, an integer
`deadlineAtMs`, a `toolId` or a `registrationId` is refused with an `invalid_invocation` error
result and the handler is not run; one without a usable `requestId` is skipped.

### Permissions

The Gateway's MCP access list decides `list`, `call` and `provide` independently, per agent,
principal, role or group and per provider or tool:

- `tools()` returns the tools you may **list**, not necessarily call.
- `call()` of a tool you may not call resolves `isError: true` with the text
  `not allowed to call <name>` (no throw), before the hub is contacted.
- `serve(providerId)` needs the `provide` right for that provider id; by default only
  operators have it. Without it registration is refused with `McpProviderError`
  (`statusCode` 403) and `serve()` rejects at once. A provider id held live by another
  principal is refused with 409 `provider_conflict`.

### Deadlines, concurrency and stopping

- At a call's deadline `serve()` posts a timeout result and aborts `ctx.signal`. JavaScript
  cannot stop a handler that ignores the signal.
- `concurrency` bounds invocations, not the work they started. An invocation keeps its slot
  until its handler's promise settles, but for at most **5 s** after the deadline (or after a
  stop). A handler still pending then is left running unobserved, its late result or
  rejection is discarded and the slot is reused, so such handlers can exceed `concurrency`.
- Aborting `signal` or `client.close()` aborts handlers in flight and any result post, waits at
  most 5 s for handlers, then deletes the registration best-effort within 5 s; `serve()` then
  resolves. If a registration's answer was lost or interrupted, the DELETE goes by provider
  id, which removes your principal's registration for that id.

### Recovery

- Transient failures (HTTP 408, 429, 5xx, transport errors) of the first registration and of
  re-registration are retried with backoff from 1 s doubling to 30 s, until about 5 minutes of
  waiting have passed; then the last failure is thrown. Refusals (400, 403, 409...) reject at
  once.
- When the hub forgets the registration (HTTP 410, or 404 after a Gateway restart) `serve()`
  registers again and keeps going. If the hub still holds the old lease after a Gateway
  restart (409 `provider_conflict`), it waits for that lease to lapse once.
- The lease is renewed every `leaseTtlSec / 3`. Transient renewal failures back off from 1 s
  but never wait longer than `leaseTtlSec / 3`, so renewal is retried before the lease lapses.
  Polls back off from 1 s to 30 s without a limit.
- Handler work is never replayed: a result that could not be posted is dropped, and an
  invocation is never run twice by the SDK.

Wire cases shared with the Python SDK live in `../fixtures/mcp.json`.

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
in `../fixtures/acp-duplex.json`; they are synthetic transport evidence only.

### Lens storage

A registered Lens host calls `program.lensStoreQuery(method, params)` on the
identity returned by `connectProgram`. The four supported methods are
`lens.store.read`, `lens.store.batch`, `lens.store.receipt` and
`lens.store.changes`. The daemon checks delegation. The SDK keeps numeric
RPC codes and structured error data for guarded writes. It never repeats a
write. Resolve a missing acknowledgement using the original mutation ID.
