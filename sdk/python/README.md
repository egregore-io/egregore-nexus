# Nexus Python SDK

Python 3.11+; dependency: `httpx>=0.28.1,<0.29`. Distribution name:
`egregore-nexus`; import name: `egregore.nexus`.
This repository-local package is Apache-2.0 licensed; no published PyPI release
is implied.

## Entry point

```python
from egregore.nexus import nexus            # lazy default, configured from the environment
from egregore.nexus import Nexus

mine = Nexus(url="http://127.0.0.1:4100", token=token)   # explicit
```

`Nexus` talks only to the Gateway. Nothing is read or opened until first use: an omitted `url`
or `token` falls back to `NEXUS_GATEWAY_URL` / `NEXUS_REST_TOKEN` at that point, and a missing
value raises `NexusConfigError` naming the variable. `nexus.client` is the shared Gateway
`Client`; `await nexus.close()` closes what was opened. The token never appears in `repr`.

`egregore` is a namespace shared with the Egregore framework. This distribution ships only
`egregore/nexus/` and no `egregore/__init__.py`. The import name was `egregore_nexus` and the
distribution `egregore-nexus-sdk` before this change; there is no compatibility alias.

## Identities and routes

```python
found = await nexus.identities.resolve("review")      # or "review@desk", or id=..., node=...
if found["status"] == "found":
    await nexus.send(found["route"], "hello", idempotency_key="k1")
elif found["status"] == "ambiguous":
    choose(found["choices"])                        # never guessed

operator = await nexus.identities.operator()        # the owner of this computer
me = await nexus.identities.who_am_i()              # as Nexus has verified it
async for route in nexus.identities:                # or await list(kind=..., node=...)
    show(route)

command = await nexus.send_command(operator, for_agent=review)   # {"argv": [...], "stdin": True}
```

A route is a plain dict: `id`, `kind`, `name` and `node` are for display. Store it whole and pass it
back; `send` goes by ID and looks no name up again. `resolve` and `list` also search what linked
computers share, and `notChecked` names the ones that could not answer. `operator()` and
`who_am_i()` raise `IdentityError` with a `code` when there is no single identity.

`send_command` gives the command an agent runs later to send its own message to the route, with the
text on stdin. It carries no sender and no credential, and no argument needs quoting in sh, cmd or
PowerShell. For an agent on a linked computer it raises `IdentityError` with the code `unsupported`.

An application with its own Gateway connection uses `bind_identities(request)` from
`egregore.nexus.identities`, which returns `identities`, `send` and `send_command`.
`await request(method, path, *, query=None, body=None)` sends one authenticated request to
`<gateway>/api/v1<path>` and returns parsed JSON. For an error answer it raises an exception whose
`code` is the Gateway's `error.code`.

## Consumer bus

`nexus.bus` and `client.bus` use the Gateway. A successful send admits bytes; it does
not mean the consumer has accepted them. No operation is automatically retried.

```python
from base64 import b64decode

await nexus.bus.register("worker", ttl_ms=1_800_000)
await nexus.bus.send("worker", b"\xff\x00", idempotency_key="job-42")
page = await nexus.bus.receive("worker", lease_ms=30_000)
for row in page["deliveries"]:
    await accept(b64decode(row["payload"]))  # application-defined; tolerate redelivery
    await nexus.bus.ack("worker", [row["id"]])
```

Use `worker@east` for a linked destination. To release a lease, call
`nack("worker", [delivery_id])`. Create channels with `create(channel, "normal")`
or `create(channel, "ephemeral")`; use `subscribe(name, channel)` for fan-out and
`publish(channel, payload, key="sensor")` to publish a keyed value. Read current
status with `receive(channel="sys.agent.status")`. Ephemeral values need no ACK.
Use `dlq(name, "list", limit=20)`, `dlq(name, "peek", ids=[delivery_id])` or
`dlq(name, action, ids=[delivery_id])` for `requeue`, `discard` or `expire`.
Only an explicit `all=True` selects the entire dead-letter queue for mutation.

## Automatic local agent hook

Install this SDK into the Python environment selected by Gateway and configure
`NEXUS_AGENT_OUTPUT_HOOK` with an absolute interpreter and script:

```json
{"python":"/absolute/venv/bin/python","script":"/absolute/observe.py"}
```

The complete script can be:

```python
from egregore.nexus.hooks import output_hook

@output_hook
def observe(event):
    print(event.binding["agentId"], event.document["kind"])
    return event.continue_()
```

Gateway invokes the installed callback directly in a persistent isolated Python
process. Each invocation carries the existing exact agent/runtime/session binding
and original parent-agent update, including source-observed user input. There is
no `Client`, subscription, roster discovery, bearer token, cursor, or resume call.
Gateway reconnects the private hook connection when Core restarts. Configured
Gateway startup attaches it again; Lens need not be open.

This attachment is observational: return `continue_()`. It does not attach input
transforms or apply replacement results. Existing input/control operations and
legacy logical-bus hooks retain their own semantics. Child-agent updates are
separate and are not included. Core admits an observation before the existing
volatile append; it does not wait for the callback or assert the append succeeded.

Nexus does not persist or replay hook calls. The transport is bounded (one pending
Core frame, at most 8 MiB per frame; Gateway at most 16 pending calls/16 MiB), so
overload or disconnect can drop observations. Failures are reported and ordinary
agent execution continues. Applications own persistence and recovery; a callback
return is not a Core or PACT receipt. New calls can proceed after transient failure,
but that is not recovery of dropped calls. The optional PACT integration is
configured separately and owns this single hook instead of the custom script.

## Native ACP session configuration

```python
async with Client(gateway_url, bearer_token) as client:
    acp = client.sessions.bind(agent_id, session_id).acp
    state = await acp.state()
    # Render session.configOptions without changing option/value IDs or groups.
    if "session/set_config_option" in state["methods"]:
        result = await acp.set_config_option(selected_config_id, selected_value_id)
        # result.configOptions is the full new state, including dependent options.
```

The Gateway uses the existing running session's native ACP adapter. Reads never
launch another agent, send a prompt, or change configuration. `state()` preserves
the pinned ACP initialize capabilities/auth metadata and raw native session JSON,
option order, groups, optional categories,
current values and metadata. `models()` is an optional model-category projection;
the generic configuration remains authoritative. A configured model is not proof
of the model used for a response.

Read authority requires `agent:read`; setters and `cancel()` require
`agent:configure` plus exact-session control authority. `set_mode()` uses the
native mode ID. Unsupported headed backends report no offered methods and no
invented provider catalog. Legacy native model lists are read-only: this slice
does not offer `session/set_model`.

This is a bound ACP configuration façade, not a complete external ACP connection.
`initialize()` advertises `configOnly: true`; new/load/prompt, filesystem,
terminal, permission and authentication roundtrips are not exposed here.
`AcpError` preserves the native code/message/data. Requests reject redirects,
verify exact binding headers and bound state, and cap replies at 8 MiB. Every
setter is sent once; timeout/cancellation can leave its outcome unknown. Read
authoritative state afterward instead of automatically replaying a setter.

## Owned raw ACP channel (optional extra)

Install `egregore-nexus[acp]` in your application's environment. This extra pins
`websockets==17.2` (BSD-3-Clause); the base package remains Python 3.11+ with only
httpx. WebSocket support is imported lazily. There is no local runtime discovery,
credential lookup, daemon IPC, token creation, proxy inheritance, redirect,
reconnection, or mutation replay in this client.

For an ACP-only owner, including an explicitly supplied human session:

```python
from egregore.nexus import AcpAuth, AcpClient

auth = AcpAuth(human_cookie=human_session_value, csrf=matching_csrf_value)
# Alternatively: AcpAuth(bearer=bearer_token).
async with AcpClient(gateway_url, auth=auth) as owner:
    async with owner.agents.bind(agent_id, expected_session_id).acp.connect() as channel:
        initialization = await channel.initialize()
        # Explicitly supply permission/resource handlers when your application owns them.
```

`AcpAuth` is immutable and redacted in repr/str. `None` means absent; at least one
complete family is required. Empty, malformed, or partial explicitly supplied
families are rejected before connection, even beside another valid family. Each
credential is limited to 8192 ASCII characters. Bearer uses token68 syntax;
cookies reject separators, whitespace, controls and non-cookie octets; CSRF must
also be a WebSocket subprotocol token. A complete mixed value sends both explicit
families for the Gateway's existing identity precedence. No dummy bearer is used.

The owner accepts only canonical lowercase root HTTP(S) origins (an optional final
slash is removed), with canonical ASCII/IDNA hosts or bracketed IPv6, and canonical
non-default ports. Omit default ports. Userinfo, base paths, even empty query or
fragment delimiters, whitespace, escapes and ambiguous numeric hosts are rejected.
The WebSocket handshake sends the matching derived `Origin`, only `nexus_human`
and `nexus_csrf` cookies when supplied, and the optional explicit bearer. It offers
`nexus-acp-v1` plus `nexus-csrf.VALUE` for human auth and requires selection of
`nexus-acp-v1`. Dependency client logging is disabled for this authenticated path;
the owner never discovers/refreshes credentials, reads a browser cookie jar,
inherits proxies, follows redirects, or negotiates compression.

`AcpClient` uses the same bounded channel/connector below but constructs no HTTP
client and imports neither httpx nor websockets until the relevant API needs them
(websockets is needed only for connect). It has no HTTP configuration/history/read
API or socket-injection argument. Existing `Client(gateway, token)` and its HTTP
methods remain bearer-only; its legacy ACP connector remains compatible.

`owner.revoke()` is synchronous and idempotent. Before acquisition it needs no
event loop; after acquisition use the owner on its one event loop, not across
threads. It fences new acquisition, writes, callback answers and future queued
disclosure, and starts owned shutdown. Data already returned and application
handler code already running cannot be revoked. Applications such as Lens own the
exact auth/source/target generation: revoke on known logout, identity/source or
binding changes and construct a replacement owner rather than changing identity.
An already-started network write or native operation can have unknown outcome;
revoke does not resend, cancel the agent, or kill it.

`await owner.close()` joins acquisitions, late/failed ready-socket cleanup and
network work, then cooperatively joins handlers with the existing configured
timeout. A caller cancelling close cannot cancel its registered cleanup. Incomplete
handlers remain owned and raise `AcpIncompleteCloseError` (or `AcpCloseError` for
multiple cleanup errors); release them and retry close or `await owner.wait_closed()`.
The latter can wait indefinitely for noncooperating application code and does not
claim that such code was forcibly stopped. Handler admission is shared across all
of one owner's channels (16 total); byte/frame bounds below remain per channel.

The existing bearer/HTTP owner also provides the channel:

```python
from egregore.nexus import Client

async def permission(request, context):
    # Explicitly decide from request.value["params"]["options"]. This example denies.
    return {"outcome": {"outcome": "cancelled"}}

async with Client(gateway_url, bearer_token) as client:
    async with client.agents.bind(agent_id, expected_session_id).acp.connect(
        on_permission=permission,
    ) as channel:
        initialization = await channel.initialize()
        session = channel.attach_existing()  # Local "primary" view, no RPC or launch.
        result = await session.prompt([{"type": "text", "text": "Hello"}])
        print(result["stopReason"])  # Actual native result, including "cancelled".
```

Connect only opens the exact Gateway WebSocket. Initialize is explicit; on the
current native-primary backend it returns the effective cached launch negotiation,
not a second native handshake. Supported convenience operations are initialize,
primary prompt, and explicit `await session.cancel()` notification. This does not
claim new/load/resume or headed media support. Method schema admission is not a
claim that the selected backend offers execution. Existing
`client.sessions.bind(...).acp` HTTP configuration methods retain their select behavior.

For an explicitly trusted, retained authentication-required initial launch, use
`acp.connect(intent="initial-launch-authentication")`. Omission keeps the primary path;
other values (including explicit `None`) fail before network acquisition. Both `Client`
bearer connections and the ACP-only `AcpClient` owner use this same option. The channel's
read-only `intent` records the choice; `attach_existing()` then refuses locally without
sending a frame because no primary exists yet. Initialize explicitly, inspect eligible
offered authentication methods, and use `channel.request("authenticate", native_params)`.
After actual native success, explicitly call
`channel.request("_nexus/resume_initial_launch", {})`. Only
`{"nativeSessionCreated": True, "agentPromoted": True}` certifies promotion; then close and
open a fresh ordinary channel. No helper authenticates, creates, retries or upgrades a
bootstrap handle automatically. See the [server authority and lifecycle limits](../../docs/rest-api.md#explicit-initial-launch-authentication-isolated-branch).

Omitting `client_capabilities` defaults to the implemented public boolean-config
opt-in, `{"session":{"configOptions":{"boolean":{}}}}`. Explicit `None` or `{}`
remains an empty opt-out; nested null opt-outs are preserved. This never upgrades
native initialization. The first accepted scope opt-in is fixed; changing it needs
a new channel. Unopted scopes reject mutations with predictably boolean-bearing
full results and close visibly on unsolicited boolean config, never filter full state.
The HTTP `set_config_option` helper accepts a string ID or a real `bool` (not numeric
0/1); only booleans send `type: "boolean"`. Core certifies native opt-in and the
actually offered option before mutation.

`await channel.request_raw(raw_json)` returns an immutable `AcpFrame` containing
the exact `raw` text, immutable decoded `value`, `kind`, and exact normalized
`id_key`. Native error envelopes remain envelopes. `request(method, params)` is
a convenience that generates a string ID and raises sanitized `AcpRemoteError`
on native error; inspect its `response`, `code`, `message`, and `data` explicitly.
`send_raw` sends once without awaiting a native result. Responses must match an
outstanding exact callback ticket. All decoded numbers, including error codes,
are `JsonNumber(token)` values; use explicit numeric tokens rather than Python
floats when constructing payloads. Raw text retains original whitespace,
extensions, numeric spellings, null and absent fields. Decoded duplicates,
non-UTF-8/surrogate strings, invalid envelopes, and nesting deeper than 128 are
rejected. Generic parsing does not replace Core's method/capability validation.

`channel.updates()` has one async consumer and yields raw/lossless notification
frames. These are live ACP notifications, not recorder `events.open()` history.
Advance or close the iterator to release its held delivery. The independent
receive loop dispatches callbacks while a prompt or a socket write is pending.

`callbacks={"method/name": async_handler}` registers other callbacks; a handler
receives `(request_frame, context)` and returns the result value.
`callbacks={"method/name": None}` instead selects explicit pull tickets from
`channel.callbacks()`. A ticket's `answer(result)` / `answer_raw(raw_response)` is
one-shot and scope-bound. Permission selections must exactly match an offered
option ID. Missing, throwing, self-cancelled, or invalid permission handlers
answer cancelled, never approval. Unregistered non-permission requests receive
an unsupported-method error, not fabricated success. No client resource capability
is automatically advertised; callers must not advertise handlers they do not own.

The SDK admits at most 16 MiB per message, and at most 32 MiB encoded retained
bytes / 16 retained messages in each direction. One full 16 MiB and two slots are
reserved for control traffic inside each budget. Queued and active writes, held
updates, callback originals and pending request originals remain charged. Limits
are fail-closed; an oversized control response is not split, retried, or silently
dropped. Live iterators report protocol/capacity failure rather than implying a
complete stream. These are encoded admission bounds, **not RSS bounds**. Separately,
the pinned adapter caps dependency staging at 32 MiB / 16 messages / 1024 fragments,
plus one partially parsed frame up to 16 MiB. Parser batches are 64 KiB. The single
writer can additionally stage one encoded WebSocket message up to 16 MiB plus
framing overhead; OS/TLS buffers and decoded Python objects are separate.

No prompt deadline is imposed. Cancelling a caller's request wait does not prove
native rejection or emit native cancel. Its admitted correlation remains charged
until response/close, so its ID cannot be reused early. Close immediately fences
new writes and tickets, closes the socket, settles waiters, and joins network tasks;
it does not cancel/kill the agent's already emitted work. Borrowed httpx clients
remain caller-owned.

Async handlers are genuinely SDK-owned Tasks and **must cooperate with cancellation
and yield to the event loop**. They receive `context.aborted` as well as Task
cancellation. Close waits a configurable `handler_shutdown_timeout` (default one
second) after transport cleanup. A handler that suppresses cancellation produces
`AcpIncompleteCloseError`; it is not detached or reported joined. Its channel and
join handles remain registered, with a client-wide ceiling of 16 handler Tasks.
Release the handler, then `await channel.wait_closed()` or retry `close()` to join
it. Explicit `wait_closed()` can wait indefinitely for noncooperating application
code. No late handler result can write after revocation. `client.close()` also
reports incomplete handler cleanup while still closing its other owned resources.

These tests establish synthetic local WebSocket behavior, not shipping
Core/Gateway/provider integration, official standardized WebSocket transport,
or local deployment. Nexus's WebSocket route is a custom ACP transport.

### Nexus session extensions

`attach_existing()` also has typed calls for the `_nexus/session/*` extensions. Each call is
one request, never retried, with the conversation pinned to `primary`:

```python
from egregore.nexus import NEXUS_SESSION_METHODS, nexus_extensions, nexus_session_event

offered = nexus_extensions(await channel.initialize())      # () when none are advertised
session = channel.attach_existing()
pushed = await session.send_queued_now()                     # {'outcome': 'sent'} or {'outcome': 'not_sent', 'reason': ...}
if NEXUS_SESSION_METHODS['background_task'] in offered:
    await session.background_task()
queue = await session.queue_snapshot()                       # Core's durable queue; numbers stay JsonNumber
await session.queue_mutate('edit', 'm-1', command_id=command_id, expected_revision=4, text='new text')

async for frame in channel.updates():
    fact = nexus_session_event(frame)                         # None for session/update and anything else
    ...                                                       # NexusReception or NexusRequestSettled
```

`send_queued_now` and `background_task` exist only on headed terminal bindings that advertise
them; an unadvertised or refused method raises the peer's own `AcpRemoteError` (`-32601`
unsupported, `-32000` with `data['reason']` when the outcome is not confirmed). A queue revision
conflict is also `-32000`, carries the conflict body in `data`, and leaves the channel open.
`queue_mutate` accepts `cancel`, `edit`, `reorder` and `redirect_now`; an unknown action or an
empty `client_mutation_id` raises `ValueError` before anything is sent. A result or fact with
the wrong shape raises `AcpProtocolError`. `NexusReception.request_id` is the JSON-RPC id of
the `session/prompt` it describes.

## Optional network session reader

```python
import os
from egregore.nexus import Client, StreamGap

async def observe():
    async with Client("https://gateway.example", os.environ["NEXUS_TOKEN"]) as client:
        binding = client.sessions.bind("a_stable", "s_exact")
        try:
            async with binding.events.open() as stream:
                async for delivery in stream:
                    await consume(delivery.event)
                    delivery.ack()
                    # Persist only after consuming the contiguous delivered prefix.
                    save_checkpoint(stream.confirmed_cursor)
        except StreamGap as gap:
            report_gap(gap.reason)
```

`consume`, `save_checkpoint`, and `report_gap` above are application functions.
Resume with `binding.events.open(after=checkpoint)` only when the application
has already confirmed that checkpoint. Cursors are opaque strings; the reader
verifies the v1/v2 encodings for occurrence consistency but never invents,
rewrites, or upgrades a cursor.

## Contract and delivery semantics

The streaming network operation is an authenticated Gateway `GET` to
`/api/v1/agent-sessions/:sessionId/events`, with `view=nexus`, `replay=retained`,
`agentId`, `expectedSessionId`, and optional `after`. Tokens appear only in the
Bearer header. Gateway URLs cannot contain userinfo, query strings, or fragments.
All redirects are rejected, including when an injected HTTP client normally
follows them.

Both binding response headers must exactly match before parsing data. Every
connection must prove its source descriptor and exact session before any
canonical event is delivered. Version 2 `durable-agent` sources identify a stable
`streamId`; a new daemon boot with that same stream identity reconnects from the
confirmed anchor. The occurrence envelope's `epoch` is the stable stream identity,
while `source.daemon_boot_id` reports the current transport boot. Global sequence
numbers need not be numerically adjacent within a session. Version 1
`retained-agent` sources remain explicitly legacy and boot-bound; the reader never
casts their checkpoint into a version 2 checkpoint.
Supported kinds are `text`, `thinking`, `tool_call`, `plan`, `commands`,
`user_input`, and `turn_end`. Nested canonical fields are copied losslessly,
including empty tool outputs. This is retained live agent-update data, not a
finalized-turn history or raw provider/native-transcript API.

Public `StreamSource` and `Delivery` dataclasses expose source metadata and the
original parsed descriptor/event/envelope. `Delivery.ack()` is synchronous local
confirmation of a contiguous **delivered** prefix. It is neither a server
acknowledgement, a native-source receipt, nor an exactly-once/durability promise.
Receiving or advancing the iterator does not advance the checkpoint. Later
acknowledgements cannot skip earlier unacknowledged occurrences; duplicates are
harmless. A received duplicate unacknowledged occurrence is redelivered, while
changed canonical payload for that occurrence raises `ProtocolError`. Equal text
with different occurrence IDs is never deduplicated.

If an acknowledgement advances the prefix during an already-started replay,
queued newly confirmed occurrences are suppressed only after matching retained
exact occurrence/payload proof. That proof shares the item/byte bounds below and
is released when consumed or when the connection is disposed. Changed payload
still fails explicitly; unconfirmed occurrences are still redelivered.

EOF, HTTP transport failures and availability responses (408, 429, 502, 503,
504) reconnect using only `confirmed_cursor` (or the explicit initial checkpoint).
The default `RetryPolicy(max_attempts=None, delay=0.25)` keeps the same subscription
open until cancellation. Consecutive failures use exponential backoff capped at
30 seconds; genuinely new canonical occurrences reset that backoff. Source-only
responses or duplicate replays do not reset it. Unacknowledged payload proof stays
in the same bounded ledger across reconnects.

An explicit `RetryPolicy(max_attempts=3, delay=0.25)` selects the legacy finite
total reconnect budget with a fixed delay. Allowed finite limits are 0–100 attempts
and 0–60 seconds delay. Configure the policy in `Client(..., retry_policy=...)`;
a custom async `sleep` callable can be injected for deterministic retry tests.

`StreamGap` preserves the gap envelope and reason, even if the gap precedes the
source descriptor. Non-availability HTTP errors, redirects, `stream.error` (`StreamRemoteError`),
unknown schema, binding/source/epoch mismatches, and gaps are fatal and never
silently restart at the tail. Exhausted reconnects raise `TransportError`.

## Bounds and lifecycle

`StreamLimits` defaults to a 1 MiB SSE frame, 256 unacknowledged identities, and
1 MiB of serialized canonical unacknowledged envelopes. The incremental parser
supports fragmented UTF-8, multi-line data, LF/CRLF/CR, and comments. Malformed,
truncated, and oversized frames raise `ProtocolError`.

Iteration is demand-driven: no background prefetch queue. At the item limit,
further intake waits for an acknowledgement. An event that would exceed the byte
limit raises `BufferLimitError`; no identity is evicted. HTTP transport buffers
and copies held by the application are outside this ledger budget.

Use both client and stream async context managers. `await stream.close()` or
`await stream.abort()` cancels a pending connection, read, capacity wait, or retry
and releases response resources. External task cancellation does the same. Only
one pending `anext()` per stream is allowed. `await client.close()` closes all
its streams and its owned HTTP client. An injected `http_client=httpx.AsyncClient(...)`
remains caller-owned; alternatively inject `transport=...`, but not both.

The network reader has no daemon IPC, SQLite/native database, recorder, Lens, PACT, provider
file, wake, input, or write dependency. Cross-boot replay requires a Gateway that
actually serves the durable version 2 source. Legacy retention remains boot-bound;
persisting a checkpoint or retrying cannot recover an interval the server never
retained. Retention and capture acknowledgement belong to Nexus, not to local
`Delivery.ack()`.

## Exact-session stored history and recorder health

```python
binding = client.sessions.bind("a_stable", "s_exact")
page = await binding.history.page(limit=80, direction="before")
status = await binding.recording.status()
if page["has_before"]:
    older = await binding.history.page(cursor=page["before"], limit=80)
```

These are authenticated, read-only Gateway `GET` requests to the same exact
session's `/history` and `/recording` resources. They never start a writer, warm
an agent, send input, or open a local recording. The Gateway's optional recording
integration must be configured separately. Disabled/unavailable recording raises
`GatewayError`; absence of a recording returns an empty history page.

The SDK validates both response binding headers and the versioned body binding,
including the exact configured Gateway URL. It rejects redirects and responses
larger than 8 MiB. History limits are 1–200 records; page cursors are opaque,
source/file-bound strings, not event-stream checkpoints. Stored records remain
opaque JSON to this package. Their interpretation and durable-commit guarantees
belong to the recording integration, not to the transport SDK.

## Agents

`nexus.agents` (or `Agents(client)`) is the harness side through the Gateway's `/api/v1`
REST routes: read agents and runtimes, launch, stop, restart and resume, and reach a running
session over ACP. The same calls exist in the JavaScript SDK as `client.agents`.

**Token scopes.** Reads need `agent:read`. `launch` needs `agent:launch`, and `stop`, `restart`,
`resume` and `lifecycle_status` need `agent:lifecycle`; without them the Gateway answers 403.

**A failed launch may still have started the agent.** On Nexus 3cd4b54e the Gateway waits
10 seconds for the daemon, and a headless launch can take longer. It then answers 503 even
though the agent goes on to start. Treat a `launch` 503 as "outcome unknown" and check with
`get(name)` before launching again.

```python
agents = nexus.agents
shown = await agents.get('a_ben')                 # {'agent': {...}, 'runtimes': [...]}; id or name
rows = await agents.runtimes('a_ben')             # {'agentId', 'runtimes'}; include_stopped=True for all
fleet = await agents.runtimes()                   # {'runtimes': [...]} across every visible agent
ack = await agents.launch('claude', name='worker-1', cwd='/work/repo', headless=True,
                          initial_prompt='Read the plan.', auto_reply='humans')   # {'sessionId': ...}
worker = (await agents.get('worker-1'))['agent']      # the new worker's own agent id
receipt = await agents.restart(worker['agentId'], ack['sessionId'], idempotency_key='restart-1')
status = await agents.lifecycle_status(worker['agentId'], receipt['commandId'], ack['sessionId'])
```

`stop`, `restart` and `resume` queue one durable command and return its receipt
(`commandId`, `status`, `createdAt`, `revision`, `seq`, `sessionId`); the Gateway allows them
for operators only. `lifecycle_status` returns `commandId`, `agentId`, `sessionId`, `action`,
`revision` and `phase` (`queued`, `stopping`, `resuming`, `stopped`, `resumed`, `failed`,
`cancelled` or `unknown`), plus a typed `reason` when a failure has one. `auto_reply` is
`'off'`, `'humans'` or `'all'`; omitted launch fields take the Gateway's defaults. The
owner-operator `launchConfig` is not exposed.

Prompting, cancelling and permissions are ACP, not REST. Both helpers reuse the SDK's
existing ACP surfaces on the same Gateway client and token:

```python
config = agents.config('a_ben', session_id)       # SessionAcp: state, models, set_config_option, set_mode, cancel
await config.set_mode('code')
async with agents.acp('a_ben', session_id, on_permission=decide) as channel:
    session = channel.attach_existing()           # the owned raw ACP channel described above
```

Every REST call is one request, never retried. Bad arguments raise `ValueError` before
anything is sent: ids are nonempty bounded strings without controls, and session ids,
command ids and idempotency keys follow the Gateway's exact-id rule (1 to 256 characters,
not `.` or `..`, no whitespace, slashes or controls). A non-2xx reply raises `GatewayError`
with `status_code`; a reply of the wrong shape, over 8 MiB, not UTF-8 or with duplicate JSON
keys raises `ProtocolError`. A call that misses its 35 s deadline or cannot reach the
Gateway raises `TransportError`: a lifecycle command may still have been accepted, so pass
`idempotency_key` before retrying one. `await nexus.close()` cancels calls in flight and
closes ACP channels opened through `acp()`. Wire cases shared with the JavaScript SDK live in
`../fixtures/agents.json`.

## MCP tools

`nexus.mcp` (or `Mcp(client)`) calls MCP tools through the Gateway and publishes tools of
your own. Identity always comes from the bearer token: the Gateway resolves it to your
verified Principal, never from tool arguments.

```python
from egregore.nexus import nexus

for tool in await nexus.mcp.tools():           # every tool you may LIST, all pages
    print(tool['name'], tool.get('description'))

result = await nexus.mcp.call('notes__search', {'q': 'lease'}, idempotency_key='k1')
if result['isError']:
    print('tool failed or was not allowed:', result['content'])
```

`call()` returns the MCP `CallToolResult`. A tool that ran and failed returns
`isError: True`; a call the Gateway or hub refuses (unknown tool, bad arguments, provider
offline, timeout) raises `McpError` with the JSON-RPC `code`, `remote_message` and `data`.
Nothing is retried: a call that timed out may still have run, so pass `idempotency_key`
before retrying one.

Providing tools:

```python
@nexus.mcp.tool(description='Search notes by text.', input_schema={'type': 'object', 'properties': {'q': {'type': 'string'}}})
async def search(arguments, ctx):
    # ctx.caller is the hub-verified caller; ctx.deadline_at_ms is wall-clock epoch ms.
    return {'hits': await find(arguments['q'])}

await nexus.mcp.serve('notes', concurrency=8)   # callers see notes__search; runs until cancelled
```

A handler may be sync (run in a worker thread) or async. It returns a string, a dict
(structured content plus its JSON text), an MCP-shaped `{'content': [...]}` result, `None` or
other JSON; an exception becomes an `isError` result carrying only its message. An invocation
without a caller object, an integer `deadlineAtMs`, a `toolId` or a `registrationId` is
refused with an `invalid_invocation` error result and the handler is not run; one without a
usable `requestId` is skipped and logged.

### Permissions

The Gateway's MCP access list decides `list`, `call` and `provide` independently, per agent,
principal, role or group and per provider or tool:

- `tools()` returns the tools you may **list**, not necessarily call.
- `call()` of a tool you may not call returns `isError: True` with the text
  `not allowed to call <name>` (no exception), before the hub is contacted.
- `serve(provider_id)` needs the `provide` right for that provider id; by default only
  operators have it. Without it registration is refused with `McpProviderError`
  (`status_code` 403) and `serve()` raises at once. A provider id held live by another
  principal is refused with 409 `provider_conflict`.

### Deadlines, concurrency and stopping

- At a call's deadline `serve()` posts a timeout result and cancels an async handler. A sync
  handler's thread cannot be stopped and keeps running.
- `concurrency` bounds invocations, not the work they started. An invocation keeps its slot
  until its handler really finishes, but for at most **5 s** after the deadline (or after a
  stop). A handler still running then (an async one that swallows cancellation, a blocked
  thread) is left running unobserved, a warning is logged, its late result is discarded and
  the slot is reused, so such handlers can exceed `concurrency`. A thread that never returns
  also delays interpreter exit.
- Cancelling the `serve()` task (`CancelledError` propagates) or `Client.close()` /
  `Nexus.close()` (`serve()` returns `None`) cancels handlers in flight, waits at most 5 s for
  them, then deletes the registration best-effort within 5 s. If a registration's answer was
  lost or interrupted, the DELETE goes by provider id, which removes your principal's
  registration for that id.

### Recovery

- Transient failures (HTTP 408, 429, 5xx, transport errors) of the first registration and of
  re-registration are retried with backoff from 1 s doubling to 30 s, until about 5 minutes of
  waiting have passed; then the last failure is raised. Refusals (400, 403, 409...) raise at
  once.
- When the hub forgets the registration (HTTP 410, or 404 after a Gateway restart) `serve()`
  registers again and keeps going. If the hub still holds the old lease after a Gateway
  restart (409 `provider_conflict`), it waits for that lease to lapse once.
- The lease is renewed every `lease_ttl_sec / 3`. Transient renewal failures back off from 1 s
  but never wait longer than `lease_ttl_sec / 3`, so renewal is retried before the lease lapses.
  Polls back off from 1 s to 30 s without a limit.
- Handler work is never replayed: a result that could not be posted is dropped, and an
  invocation is never run twice by the SDK.

Wire cases shared with the JavaScript SDK live in `../fixtures/mcp.json`.

## Offline verification

Run the suite against the built wheel installed in Python 3.11 or later:

```sh
cd sdk/python
python3.12 -m venv /tmp/nexus-sdk-venv
/tmp/nexus-sdk-venv/bin/pip install build && /tmp/nexus-sdk-venv/bin/python -m build --wheel -o /tmp/nexus-sdk-wheel .
/tmp/nexus-sdk-venv/bin/pip install /tmp/nexus-sdk-wheel/*.whl websockets==17.2 pytest
/tmp/nexus-sdk-venv/bin/python -m pytest -q tests
```

The hook runner tests start isolated interpreters (`python -I`), which ignore
`PYTHONPATH`, so they need the package installed in that interpreter. With only
`PYTHONPATH=src` they fail; that is the setup, not a bug. The other tests also
run with `PYTHONPATH=src`.

Tests use controllable `httpx.AsyncByteStream` transports to reproduce fragmented
frames, transport EOF/errors, pending reads, and cancellation deterministically.
They also consume the shared fixtures in `sdk/fixtures/`. No running Nexus home,
runtime, provider, or real bearer credential is needed.
