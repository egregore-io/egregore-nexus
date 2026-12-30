# REST API

[← Nexus docs](README.md) · see [getting-started.md](getting-started.md) to run the gateway

The gateway exposes the bus over a REST API under `/api/v1/*`. This is the front door for
humans and external HTTP clients. Under the hood each endpoint is a thin translator: reads and
writes cross the daemon's boot-scoped local IPC endpoint. The daemon owns transport/runtime
authority; canonical product reads use the Gateway's own projected store, not the daemon database.

CLI/MCP `dm`, `post`, `reply`, `publish`, and generic `send` use the same Message Post
command-intent path.

All examples assume the gateway on `http://localhost:4100`. If that port is occupied, the gateway
falls back through `4101`-`4110`; `NEXUS_GATEWAY_PORT` requires an exact port. Check `pnpm dev`
output or `~/.nexus/gateway.json` for the active URL. JSON on the wire is camelCase.
Production daemon boots supervise the gateway process and restart it after an unexpected exit, so
`gateway.json` is normally rewritten by a live daemon-owned child. Set `NEXUS_GATEWAY_SUPERVISE=0`
only when you intentionally run the gateway yourself. Detached/service daemon starts pass
`NEXUS_GATEWAY_DIR` to the foreground daemon when the lifecycle command can resolve the local
gateway package; manual foreground runs can set the same variable explicitly.

For headless deployments that need only the API/protocol gateway, run:

```bash
pnpm --dir gateway/gateway start:api
```

That mode uses the same port discovery and serves `/api/v1/*` plus network MCP at `/api/mcp`.
Webconsole routes intentionally return `404`, so the API can run without requiring the UI route
tree. The umbrella `pnpm --dir gateway start:api` script delegates to the gateway package for
compatibility; webconsole development/build commands live under `gateway/webconsole`. API-only
mode defaults to `--discovery=none` so local smoke tests cannot overwrite the shared
`~/.nexus/gateway.json`; pass `--discovery=write` only for a production API-only gateway instance.
Discovery writers remove their own record on clean exit, and discovery consumers should verify the
recorded PID plus `/api/v1/health` before using the URL. The package split does not change the
gateway URL contract used by Lens or other local clients.

## Canonical runtime WebSocket snapshots

Use the existing `/api/agui/ws` socket without an observe target. Send:

```json
{"t":"runtime.subscribe","subscriptionId":"connection1/brief1","agentId":"a_exact"}
```

The first successful response is a complete canonical snapshot, including stopped history:

```json
{"t":"runtime.snapshot","subscriptionId":"connection1/brief1","agentId":"a_exact","sequence":1,"runtimes":[]}
```

Rows have the same runtime fields as `/api/v1/agents/:agentId/runtimes?includeStopped=true`,
including optional validated `modelReport`. An empty list is authoritative absence, not a read
failure. Native reporting capabilities/collectors are still being integrated; no observation means
unavailable, not zero usage or an inferred quota/context value.

Every read uses the socket's credentials through that authenticated REST route. Post-commit Gateway
change signals trigger serialized rereads; a signal during an awaited read invalidates that read.
Read/authentication failure sends `runtime.unavailable` with the same IDs, the next `sequence`, and
one bounded `reason`: `unauthorized`, `notFound`, `unavailable`, or `invalidSnapshot`. A stalled
read becomes unavailable after five seconds; a replacement read is not started until the original
settles. No internal error detail or raw obsolete projection payload is sent.

Sequence starts at one and advances for snapshots and unavailable frames within one subscription;
it is **not** a durable replay cursor. No `afterSeq` is accepted. On reconnect use a fresh
subscription ID and wait for a fresh complete snapshot. Key delivery by socket generation and
subscription ID, then exact agent/runtime and durable `modelReport.reportRevision`. Invalidate
live availability on disconnect/unavailable/replacement; stopped or inactive-observer evidence
is historical. Never sum repeated cumulative snapshots or derive remaining context from lifetime
token totals.

Send `{"t":"runtime.unsubscribe","subscriptionId":"connection1/brief1"}` to stop a reader.
Subscription IDs are nonblank, control-free, at most 128 UTF-8 bytes, and cannot be reused on the
same socket (even after unsubscribe). Reuse is rejected without replacing the existing reader.
There are at most 16 active and 128 lifetime subscriptions per socket. Invalid controls receive
the existing `input.err` frame. Backpressure closes the socket with code 1013; reconnect rehydrates
instead of pretending a dropped snapshot was delivered. There is no second fleet/telemetry bus.

## Auth

Auth lives **only** at the gateway (the daemon behind it has no browser login state).

- Local mode is zero-login. By default, loopback gateway runs stamp the local operator caller on
  web-console/API writes, so local development does not require a browser login.
- Remote mode requires a human login. If the gateway is server-configured as remote, public, or
  allow-remote, human web/API routes require a valid `nexus_human` cookie. The mode is never inferred
  from request headers such as `Host` or `X-Forwarded-For`.
- Programmatic clients use scoped REST bearer tokens issued by the gateway. Tokens resolve to the
  same Principal shape as a browser login (`actor`, `project`, `tier`, `scopes`, credential facet),
  are stored hashed, expire, refresh through a rotating refresh family, and can be revoked.
- Authorization checks enforce both tier and scope. A token can only exercise capabilities within
  its actor tier; `admin:*` scope on an agent-tier Principal still cannot call Admin-tier routes.
  Web terminal attach uses the dedicated `agent:attach` scope so it can be granted separately from
  agent reads, launch, or admin operations.
- Operator authority (T-1296): the routes and daemon methods below that say "operator" admit the
  local human operator and a **privileged agent**: a local agent authenticated with its own
  credential (bearer or registered client key) whose tier is Admin, granted through the keyring.
  A privileged agent may stop, restart, resume, recover and switch any agent session (protected
  ones included), press send-now, manage MCP grants, the MCP ACL and other Principals' providers,
  set `metadata.role`, attach to headed terminals, and list, show, revoke and restore system
  identities. It is refused daemon stop, shutdown and restart, agent delete and remove
  (`DELETE /agents/:id` except `?evict=1`), granting or revoking the admin tier,
  `metadata.default_mode`, minting a system identity credential (`ensure`), raw store read and
  export (`local.store.read`, `local.store.export`), and anything that acts
  as the human (reading as another name, settling a human's reads, resolving which caller holds a
  handle, minting tokens under another name, owner devices and peer links). Remote, peer-delegated,
  device, guest and system callers never have operator authority. See
  [privileged agent](contracts/privileged-agent.md).
- Entity metadata routes are intentionally ungated beyond authentication: any authenticated
  Principal may read or replace the opaque JSON bag on a project-scoped message, session, thread,
  or agent. Two agent keys are the exception: `metadata.role` is operator-only and
  `metadata.nexusAclAudit` is daemon-owned (see [Agent metadata](#agent-metadata)).
- Signed source pushes are their own source-HMAC facet. After HMAC verification, the gateway stamps
  a source Principal on `source.push`; it does not fall back to the local operator outside local
  zero-login mode.
- Remote cookie-backed mutations require the `x-nexus-csrf` header to match the `nexus_csrf` cookie.
  Bearer-token requests and signed source pushes do not use CSRF because they are not browser-cookie
  credentials.

REST bearer clients send:

```
Authorization: Bearer <your key>
```

A missing, expired, revoked, or under-scoped Principal returns `401`/`403` before command ingress.

```bash
# local mode (default)
curl -s http://localhost:4100/api/v1/members

# with a scoped REST bearer
curl -s http://localhost:4100/api/v1/members \
  -H "authorization: Bearer $NEXUS_REST_TOKEN"
```

## Exact-session ACP configuration (SDK branch)

This additive foundation uses the existing running agent's ACP adapter. It is not
a complete public ACP server and does not start a separate agent for headed
sessions. The Gateway exposes:

| Endpoint | Authority | Result |
| --- | --- | --- |
| `GET /api/v1/sessions/:sessionId/config?agentId=:agentId` | `agent:read` plus session read ACL | Full native configuration and capabilities |
| `GET /api/v1/sessions/:sessionId/models?agentId=:agentId` | Same read authority | Optional model-category projection, raw configuration retained |
| `POST /api/v1/sessions/:sessionId/acp?agentId=:agentId` | `agent:read` for negotiation/state; `agent:configure` plus control ACL for mutations | ACP JSON-RPC response |

An optional `expectedSessionId` must match the path. Successful/bound responses
include `x-nexus-agent-id` and `x-nexus-session-id`; unauthorized responses do not
disclose binding. An explicit invalid credential cannot fall back to local
operator authority. A viewer grant allows reads, not setters.

The configuration envelope is `{version:1,binding:{agentId,runtimeId,sessionId},
backend,revision,initialize,session,methods}`. `initialize` retains the pinned ACP
capabilities/auth metadata; `session` retains raw native JSON, including
groups/order, optional categories, current values,
dependent options and metadata. Unsupported headed adapters return null native
state and no offered native methods. State revision is configuration evidence,
not a durable recording cursor or an actual-response model report.

The bound JSON-RPC façade accepts `initialize`, `_nexus/session/state`, and offered
`session/set_config_option`, `session/set_mode`, `session/cancel`. The latter is
normally a notification. Use the public exact session ID in params; Core resolves
and verifies its native session ID. A setter returns native full state, not a
synthetic acknowledgement. Example:

```json
{"jsonrpc":"2.0","id":"choice-1","method":"session/set_config_option","params":{"sessionId":"s_exact","configId":"native-option-id","value":"native-value-id"}}
```

`initialize` explicitly advertises `configOnly:true` under `_meta.nexus` and does
not claim public new/load/prompt, auth, permission, filesystem or terminal support.
The native adapter supports actual offered select values and negotiated booleans. Boolean
setters use `type:"boolean"` and a real boolean `value`; numeric 0/1 and strings are not
coerced. Native boolean support must have been advertised at the connection's bootstrap;
these HTTP reads/setters cannot upgrade an already-running connection. Legacy `models` remain
read-only and `session/set_model` is not offered. Unknown methods/invalid params
return JSON-RPC errors; native errors preserve code/message/data. Transport loss
can leave a mutation outcome unknown. Gateway and SDKs never automatically replay
setters. Read current state after an ambiguous outcome.

For headed sessions, GET `models` includes `reportedActive` from the daemon observation
for the exact agent, runtime and session. A revoked observer or mismatched native root
cannot supply the current model. It is null until an observation is available.
If the stored report is unreadable, `reportedActiveReason` explains the missing
observation and the native catalog remains available.
Claude reports `kind: "responseReported"` from its last observed assistant record.
Codex reports `kind: "configured"` from thread setup, a later native settings
notification, or an independent read of the loaded thread configuration. The object includes `modelId`, `source`, `observedAt` (Unix milliseconds)
and `effort` when the native source supplies it.

Model projection does not flatten grouped options or guess category-less options
are models. Configuration, desired selection and the model reported for a real
response are separate facts. Existing prompt `modelSelection` is not this setter.

A successful headless ACP setter response that returns a valid model-category
option updates configured-model observation in native receive order, using the
same current connection, request and native-root fences as the configuration
catalog. A separate `config_option_update` notification is unnecessary; a later
native notification still takes precedence. Requested values, failed or unknown
responses and unrelated effort selectors do not establish a model observation.
This reports native configuration only, not the model used for a response.
An explicit `sessionId` in the native setter result must match the correlated
native session. A foreign, empty or null identity is rejected as an invalid
response before catalog updates, configured publication or a successful raw/facade
acknowledgment; absent identity retains the request's existing native-root fence.

For headless Codex resume, the adapter opts into a model-only restore hint from the
same agent/session's last validated configured observation, including an inactive
observation retained after stop. The backend, native source, durable report/owner
revision and native resume root must match; missing, invalid or foreign-root
metadata cannot seed the restore. The hint is captured before the new observer
replaces old evidence, and is not itself published as current model evidence.
Codex applies it only to that bridge process's `CODEX_CONFIG`, preserving unrelated
settings and leaving vendor files untouched. The newly loaded native root, offered
model and configured model must agree before publication or prompt admission.
A failed, unavailable or mismatched restore fails resume without falling back to
`session/new`. A replacement restore claim durably marks configured evidence
`unknown` with reason `observerReplaced` until fresh native confirmation is published.
If that unpublished attempt fails, a later retry refuses the inconclusive history
instead of silently adopting the provider's startup default. Unpublished native
metadata cannot replace that marker, and stale cleanup cannot overwrite another
owner's observations. A single proven native root is used for capture and load;
matching canonical roots or a positive legacy row can select the root, while
contradictory roots are refused. Before binding or emitting `agent.spawned`,
publication compares the prior captured capsule/root with current ownership and
commits the actual native root plus ACP transport in one identity transaction.
Split compatibility rows are advanced by a separate selected projection before
binding: it checks the prior exact agent/session/harness/root/transport and the
committed canonical root plus observer owner. Thus an explicit no-hint fallback
from A to B publishes B/B and a later cold wake can resume B. These two authorities
are not one atomic transaction. Projection refusal or write error makes that
resume unavailable and prevents binding and spawn publication; it never rolls back canonical state or repairs by SID alone,
and does not promise automatic recovery after a projection failure. An unsplit legacy row
without a capsule remains eligible only with positive exact agent/session/harness,
ACP transport and existing native-root provenance. The existing cold
self-registered/legacy ACP path may open a fresh native session without a resume root when no model/native
history would be discarded. This is not a fallback for failed restoration:
rootless observed, invalid or `observerReplaced` history remains refused.
A failed provenance transaction leaves the prior roots unchanged, emits no
spawn event and disposes only its unpublished adapter. A captured in-memory
incarnation fence refuses a replacement during the store await without removing
or killing that replacement. The reviewed revive path holds its lifecycle lease
through binding and success-event publication. Generic no-hint resume may retain
its existing fresh-session fallback only when that same adapter actually failed
resume and successfully opened a new session; root mismatch alone grants no such
permission, and configured-model restoration never uses this fallback.
A self-registered compatibility row may keep a NULL transport after first open;
on a later cold wake, a canonical ACP runtime with matching agent/session,
harness and proven native root can supply the retained model history. Positive
conflicting or unknown transport tokens do not gain that compatibility exception.
No picker setter or prior user prompt is replayed. Stored configured
observations carry no effort, so Nexus neither infers nor overrides effort here;
actual response-model evidence remains separate and may be unavailable.

### Deferred native model configuration

An adapter may defer model-category configuration pending authenticated real-binary
verification (via `AcpEngine::with_model_configuration_verified(false)`). When
deferred, its native state carries
`reason: "native_model_configuration_unverified"`; the model projection is
`availability: "unavailable"` while preserving the native configuration, selectors,
configured model and generic methods. The native engine rejects model-category
setters before dispatch through both the HTTP facade and live ACP channel.
Unrelated configuration, mode changes and cancellation retain their existing gates.
This admission policy survives connection replacement and revival. Antigravity ACP
(`agy acp`) is real-binary verified and enabled by default. The default for
other adapters preserves existing behavior and does not certify account usability.
No model is probed and no credentials or account settings are changed by the gate.

### Headed model picker

Read `GET /api/v1/sessions/:sessionId/models?agentId=:agentId`. When the bound
transport offers `_nexus/session/queue_model_switch`, the picker can submit a
`modelCatalog.options[].modelId` and optional `effort`. Each entry carries a display
`name`, an `efforts` array, an `effortAvailability` state (`"available"`,
`"unsupported"`, or `"unavailable"`, with `efforts: []` whenever `"unavailable"`),
and optional `description`, `resolvedModelId`, and `alias` metadata. Both the top-level
response and `modelCatalog` expose an `effortAvailability` summary (for headed
transports derived from `modelCatalog.effortAvailability`, and for headless ACP
`"available"` when `configOptions` includes a `thought_level` selector, else
`"unavailable"`). An unavailable catalog carries a reason. A pre-thread Codex
session reports `awaiting_native_thread` until a native client and thread are bound.
Claude reports `awaiting_native_session` until it can identify the native session, and
fails closed with `native_model_catalog_unavailable` when its CLI initialize probe
cannot be completed.

| Transport | Catalog source | Selection |
| --- | --- | --- |
| Headed Codex | Visible entries from all pages of the bound app-server's `model/list`, using the thread's observed provider when known and the connection default otherwise. | Core validates the model and optional effort against a fresh list for the same provider. The next Nexus `turn/start` on this thread carries the choice. |
| Headed Claude Code | `claude.cli.initialize` discovered from the installed `claude` binary in the launch context via its non-LLM `stream-json` `initialize` control handshake (cached per binding, zero hard-coded aliases). Entries include `resolvedModelId`, `description`, `efforts`, and `effortAvailability`. | The daemon validates against the live discovered catalog and queues `/model <modelId>` and/or `/effort <level>` (skipping `/model` when only effort changed). Confirmed per-agent `--model`/`--effort` flags are preserved across revive without setting `CLAUDE_CODE_EFFORT_LEVEL`. Live `reportedActive` (`source: "claude.statusline"`) reports same-snapshot `modelId`, optional `effort`, and resolved `choiceId`. Claude Code may also **save the model as the user's global default**. |

Codex removes a queued model from this binding's choices after an exact,
structured native `model_not_found` error, including a correlated `turn/start`
RPC rejection. Queue admission rechecks this negative evidence after reading
the native list. Message text, transient failures, retrying errors and foreign
thread/turn errors cannot hide models. Native `account/updated` or a new native
connection clears these binding-local refusals. Refusals from requests dispatched
before an account update cannot suppress models for the new account. After a
same-turn native model reroute, an unlabelled failure does not prove the requested
model unusable; an explicit native model id must attribute that refusal. The native list cannot prove
entitlement before a model has been attempted. Nothing probes refused models
or changes account settings to discover eligibility.

Submit one JSON-RPC request to
`POST /api/v1/sessions/:sessionId/acp?agentId=:agentId`. Use the same session
in the URL and params. This example assumes the Codex catalog offers the pair.

```json
{"jsonrpc":"2.0","id":5,"method":"_nexus/session/queue_model_switch","params":{"sessionId":"s_exact","modelId":"gpt-astra","effort":"high"}}
```

The result contains `modelSwitch`. Read the same field on the next `GET /models`
to follow progress. The root `modelSwitch.bindingId` identifies one controller
incarnation even before its first request; each request fact carries that
`bindingId` and a monotonic binding-local `requestId`. Revival creates a new
binding id even when durable agent/session labels survive. Clients capture their
own pair only from the direct mutation receipt, never a shared catalog's latest
choice or timestamps. Subsequent sent, confirmed and rejected facts must match
both ids. A changed root binding retires old pending correlation without claiming
success or automatically retrying. A receipt proves queue ownership, not native
model success. Claude can replace or coalesce an unwritten queued choice using
a fresh id and authorization only before any native write or barrier. Staged,
manual or sent switches cannot be coalesced into another caller's receipt; an
in-progress terminal command or barrier rejects another request without reusing
the prior caller's receipt. Queue state has the
lifetime of the live binding. An HTTP timeout can leave the outcome unknown.
Read the status before deciding whether to submit again.

| Field | Evidence |
| --- | --- |
| `requested` | Nexus queued this choice. |
| `sent` | For Claude, Nexus submitted the command. For Codex, `evidence: "local_admission"` records writer admission. A correlated reply upgrades that to `native_receipt` and can supply `nativeTurnId`. |
| `confirmed` | The harness reported the observed model. Codex native settings or loaded-thread readback describe current configuration, without proving that this request caused it or that an inference used it. Claude reports the resolved model through its native switch hook or a fresh, matching change in its observed response model. |
| `rejected` | A validation or delivery failure, with a reason. A native error after dispatch can have an unknown effect. |
| `rerouted` (Codex) | The harness reported a different model for the identified turn. |

After a Codex choice receives its own native `turn/start` reply, Nexus makes one
metadata-only `thread/read` (`includeTurns: false`) on the same connection, with a
two-second deadline and no retry. Matching model and explicitly requested effort
can confirm current configuration with source `codex.appserver.thread/read` and
kind `configured`. The confirmation's `nativeTurnId` correlates the read to the
accepted start; it is not execution telemetry. An unloaded thread, missing or
mismatched metadata, timeout, account change, newer choice, newer native settings,
retired binding or superseding read cannot confirm the request. Native response-model
evidence remains separate and may remain unavailable. Failure to read configuration
does not replay input or change an accepted turn's delivery outcome. Native active-turn
and input ownership are recorded before optional metadata work; cancelling that
work preserves the accepted turn and the next-turn queue boundary.

A null fact means Nexus has no such evidence. A reported response model, a native
configuration change, and a prompt delivery receipt each answer a different
question. Codex may send no settings update when the requested settings already
match. When Claude reports `needs_confirmation_in_terminal`, inspect the terminal
and resolve any dialog there. Resubmit any prompt Nexus withheld from the dialog.
Display confirmation only after the harness supplies fresh evidence.

Typing `/model <id>` into the headed agent conversation uses this configuration
operation. Selecting a model supplies no prompt text. A later ordinary prompt
retains its own delivery and receipt. Model and effort are never carried on Codex
`turn/steer`.

The picker follows the existing bound configuration authority. Reads require
`agent:read`. A mutation requires `agent:configure` and an authorized
controller for that exact agent and session. The Gateway checks the caller's
identity and grant bindings. Core independently checks the current runtime and
owner, self, admin or bound `co_owner` grant in
`daemon/services/acp_session.rs::authorize`. A `viewer` grant only authorizes
reads.

## Live ACP WebSocket (isolated SDK branch)

`GET /api/v1/agents/{agentId}/acp?expectedSessionId={sessionId}` upgrades to a
**custom** WebSocket transport carrying standard ACP JSON-RPC text messages. It
is not a claim that ACP has standardized this WebSocket transport. Both packaged
and API-only Gateway use the same dispatcher. Existing HTTP configuration
conveniences above remain separate.

The default live profile controls an existing native-ACP primary conversation;
it does not create/load a conversation or launch an agent. A separately granted,
restricted same-process creation profile is described below. Native negotiation
offers only implemented methods. Non-owning read-only attachment and headed
adapters are explicitly unsupported in this profile, not silently emulated.
Its cached `initialize` omits native `authMethods` and `agentCapabilities.auth.logout`
because ready attachments cannot execute authentication/logout. The original native
negotiation remains retained; the separate initial-launch authentication profile
keeps its existing native authentication advertisement and policy.

An Agent-owned native primary prompt also has an optional canonical `agent.update`
projection through the ordinary event sink. Its `user_input.text` is a text-only
view; `originalContentJson` preserves the original lexical prompt array, including
non-text blocks and extensions. Namespaced `_meta["io.egregore.nexus/acpObservation"]`
captures trusted caller identity, the resolved target, native owner/root and the
actual native request key as the opaque `nativeRequestIdJson` string, not caller
access keys or caller-supplied metadata authority. `local_write_flushed` describes
only the local transport boundary, never native/model acceptance. Renderable
updates retain opaque original native JSON alongside a selected portable projection;
same-root notifications received before this prompt's own native write attempt are
not attributed to it. Native read-before-flush output is held until its input gate opens;
nonportable numbers/private serialization-token fields can be omitted explicitly
from that selected view. The omission flag describes omissions performed by this
projection, not prior decoder normalization or a fully lossless selected view;
selected-number magnitude is compared as an exact decimal value to `9007199254740991`,
not rounded to test that boundary. The opaque original remains authoritative.
This is not a full ACP transcript or recording protocol.

Each exact Agent binding shares a limit of 16 queued-plus-in-flight observations
and 16 MiB of charged encoded retained payload (including a complete encoded-copy
allowance) across prompts and public reattachments. Completed native prompts do
not replenish capacity still retained by old drains. Each complete serialized
`WsEvent` envelope is capped at 8 MiB. Input is reserved before evidence/text
copies; output preflight is conservative and may stop optional capture even below a raw
frame threshold. Overload or a five-second event-sink wait stops this projection with
a payload-free diagnostic; native execution, public frames and permission callbacks
continue unchanged. There is no disk queue, retry or replay. Public channel close
neither cancels the native turn nor ends its active accounting. Only an actual correlated
prompt result supplies `turn_end`; send/cancel/close/EOF/quiescence do not manufacture
success. Received completion facts may drain after ordinary EOF. Known Agent/native-owner
or changed-primary-root retirement cooperatively suppresses remaining old observations;
it cannot undo a sink hook or append already performed. Secondary contexts remain raw-only
and never enter this primary canonical projection. Observation order is per prompt;
bounded drains for sequential native prompts can overlap and do not establish a
cross-prompt chronology. Their exact native request keys distinguish those facts.
For `session/update`, which carries a session ID rather than a request/turn ID, that
key describes the captured local prompt observation window, not a provider-supplied
per-frame request join. Only the JSON-RPC prompt result has direct native request-ID
correlation; unrelated native activity within an indistinguishable same-root window
cannot be ruled out by this projection. Raw ACP frame order is unchanged.
Downstream hook invocation/framing, Gateway/SDK framing and recorder serialization
have their own independent limits and expansion. This projection's envelope cap
does not certify downstream hook or recorder admission, delivery or persistence.

Live boolean config requires a separate public-client opt-in in the first cached
`initialize`: `clientCapabilities.session.configOptions.boolean: {}`. This does not
rerun native initialization. Omission/nested null is unsupported; the scope contract
cannot later be changed. Full boolean-bearing setters and restricted creation are
refused before predictable native effects for unopted clients. Unexpected native
boolean config closes that scope visibly without stripping state or rolling back
an already-emitted mutation. The Python/JS live initialize helpers opt in by default
when capabilities are omitted; explicit empty/nested-null opt-outs remain unchanged.

Opening requires `agent:read`, `message:send`, `agent:configure` and current control
ACL. Bearer clients use the Authorization handshake header. Browser cookie clients
must send their matching CSRF proof as `nexus-csrf.{cookie-value}` in the offered
subprotocols, alongside `nexus-acp-v1`; Gateway selects `nexus-acp-v1`. Origin must
match the Gateway request origin. Never place tokens or CSRF secrets in the URL.
For TLS termination, configure `NEXUS_WEB_PUBLIC_URL` (or `NEXUS_PUBLIC_URL`) to
the trusted external HTTP(S) URL. Both bootstraps use its origin; request-supplied
`Forwarded`/`X-Forwarded-*` headers never establish origin trust.
The selected principal, runtime, exact session, scopes and ACL are checked again
before each operation and output disclosure; a changed credential cannot silently
become a different bearer or local operator.

Each explicit `session/cancel` requires current `agent:read`, `agent:configure` and control ACL.
It does not require permission to send a new prompt. Withdrawing configuration authority prevents
later cancellation frames even if message sending remains authorized.

Conversation creation is a separate authority boundary: `session/new`, when offered by the
backend, additionally requires current `agent:attach` as well as controller read/send/configure
scopes and control ACL. Even same-process creation may execute existing workspace hooks. This
Gateway check does not enable Core's independent captured workspace/bootstrap policy. On this
isolated branch only, trusted daemon setting `NEXUS_ACP_SESSION_CREATION=restricted-workspace`
before a fresh native binding enables that backend's restricted creation profile. Unset/`deny`
keeps creation unsupported; invalid settings fail startup. Existing connections are not upgraded.
The request is limited to the captured canonical absolute workspace, empty MCP servers, no added
roots and no nonempty metadata/expansion fields. Existing native process/workspace hooks and
settings may execute: this is not a sandbox. One attempt/channel, one pending/connection and
eight lifetime attempts/connection bound uncertainty without retry or automatic cancellation.
Returned conversation aliases are channel-local; late results/aliases cannot be adopted by a
replacement channel. Secondary contexts do not become primary transcript/config/model/history.
See [restricted creation](acp-passthrough.md#restricted-same-process-conversation-creation) for
the source/provider/installed limitations. No load/list/resume/delete support is implied.

### Explicit initial-launch authentication (isolated branch)

An additional `intent=initial-launch-authentication` query selects only an exact retained,
authentication-required initial headless launch. Omitting it preserves primary attachment;
omitting a conversation ID does not select authentication. Unknown or duplicate query keys
and intent values are rejected. Headed/priority owners remain unsupported without fallback.

This requires trusted **Core** setting `NEXUS_ACP_AUTHENTICATION=agent-methods` before creating
the native binding. Unset/`deny` denies retention; invalid values fail startup. Public spawn
metadata, client environment and bearer scopes cannot enable it. The installer does not persist
this setting. Initial-prompt launches are excluded before retention and never replayed.

Opening and every bootstrap disclosure require current admin/control authority; the Gateway
requires read/send/configure/admin scopes, and `_nexus/resume_initial_launch` additionally
requires `agent:attach`. Core independently resolves canonical current admin/write authority
and the captured trusted launch grant. Gateway credentials are not native credentials.

The bootstrap channel offers cached initialize and only eligible actually offered native
authentication/logout operations. After definitive authentication success, an explicit
`_nexus/resume_initial_launch` request with `{}` continues the original native creation once,
using its retained parameters. It does not launch another process or accept a new workspace.
Public success is `{ "nativeSessionCreated": true, "agentPromoted": true }` only after checked
identity/process persistence, original observer activation and exact native adoption. Private
promotion acknowledgments never constitute public completion. Native auth errors remain raw.

The launch response remains address-only `{sessionId}`, not readiness. Retained pending launches
first require a checked original PID/PGID ledger; this does not prove current process liveness or
eliminate the spawn-to-ledger crash window. Pending, promoting and failed promotion are not
automatic respawn opportunities. One active native auth/control operation, eight combined
lifetime auth/logout attempts and one initial continuation bound this profile. Existing native
open/latch failures leave it nonready; no automatic authentication, creation, reconnect or retry
occurs. Known channel/shutdown retirement before Ready prevents promotion; later retirement
cannot roll back an already committed Ready state. A fresh ordinary channel is required after
promotion—the bootstrap handle is never upgraded. This source capability does not certify an
installed deployment or provider authentication flow.

Text frames retain their raw JSON, including large integers, null/absent values
and extension fields. Binary frames, malformed/duplicate-key JSON and frames over
16 MiB close the channel. Live admission is bounded to 16 queued frames and 32 MiB
per direction, with bounded request IDs; overflow is visible channel loss, not a
durable queue. A permission request can be answered while a prompt is pending.
Core independently validates each exact callback instance and answer.

The opening handshake has a deadline; the live channel has no added whole-turn
deadline. Disconnect/abort rejects local waits and joins owned transport resources;
it never automatically resubmits a prompt, permission answer or setter, kills the
agent, or cancels another controller's turn. An already-emitted operation can have
an unknown outcome. This profile alone is not complete ACP lifecycle certification.

### Headed Codex structured bridge (source-only limited profile)

The headed priority route now owns a `CodexAcpSessionPort` over the already
published app-server client and native thread. Production composition is
**denied by default** and returns unsupported without a hidden headless fallback.
No public request, launch environment, native approval mode, or automatic approval
setting grants access. A trusted daemon operator may explicitly opt in with
`NEXUS_ACP_HEADED_CODEX=existing-unattended` before constructing Core; unset/`deny`
denies access, and invalid values (including invalid UTF-8) fail startup. Core reads
this fixed setting once, never from project, launch, channel, or caller metadata.
Trusted Rust embeddings can instead provide an explicit unattended authorization
policy. Ordinary Core caller authentication and target ACLs still apply.

This is a source capability, not an installed-service availability claim. The
installer does not persist arbitrary exported environment variables. Local service
activation requires separately pinned operator-owned service configuration; this
change does not modify or activate any installed service.

For an explicitly authorized embedding, this `StructuredBridge` offers only
standard v1 `initialize` and `session/prompt` on the existing public `primary`
conversation. SDK `attach_existing` is a local helper, not another wire method.
Prompts must contain nonempty ordered text blocks only; mixed image/audio/resource
content and foreign contexts are rejected before native emission. Each block maps
to one native input on the captured private thread. There is no new process,
thread creation, recovery, replay, implicit cancellation, or whole-turn timeout.

Text deltas and supported tool item start/completion updates require explicit
native thread and turn identity. Early updates remain bounded unowned candidates
until the exact native start response proves the turn. Foreign turns/children are
not adopted. A start ACK is never a prompt result: only the owned native completed
terminal produces `end_turn`, and an interrupted terminal produces `cancelled`.
Native failed/start-error evidence remains distinguishable; malformed, ambiguous,
or lost evidence fails unknown. Mapped messages retain complete original native
evidence in `_meta.nexus.codexNative` (or `error.data.nexus.codexNative`), without
transcript truncation or numeric reserialization; this is explicit mapping, not
raw ACP protocol transparency.

The shared native data budget remains eight operations, 64 retained frames,
32 MiB total charged retention, and 16 MiB per frame, with the existing independent
control reserve. Raw candidates, requests, and mapped outputs share these bounds;
conservative serialization reservations may refuse messages earlier than the
frame maximum. Overflow is visible `StreamGap`, never successful completion.
Closing joins attachment-owned work and wakes readers without interrupting the
native turn or killing the connection. Already-admitted native correlation stays
with the existing client until settlement/EOF and cannot be adopted by a successor.

Native approval callbacks retain the existing legacy forwarder as their sole
answer owner; this profile does not offer ACP permissions or client-controlled
callbacks. Images, audio, resources, native authentication, new/load, configuration,
and cancel are unsupported. Managed-provider and installed-mode qualification,
full media mapping, and complete D3 support remain pending.

### Headed OpenCode structured bridge (source-only text profile)

The existing headed plugin queue can expose a text-only `StructuredBridge` on
the already registered public `primary` conversation. It uses the same native
root and execution lane as ordinary turns, never a second process/session or
execution queue. Existing constructors deny attachment. Trusted Core construction
can explicitly select `NEXUS_ACP_HEADED_OPENCODE=existing-native-policy` (unset or
`deny` denies; invalid values, including invalid UTF-8, refuse the headed launch
before effects). This setting is read in the Core process during bridge
construction, not from child launch environment, project metadata, caller headers
or native permission defaults. Rust embeddings can supply the explicit trusted
construction policy. Normal caller authentication and exact-target ACLs still
apply. This does not persist service environment or claim installed availability.

Only v1 `initialize` and `session/prompt` are offered. Prompts require nonempty,
ordered text blocks on `primary`; mixed content, foreign agents/runtimes/contexts,
missing launch roots and dead bindings are refused without native submission.
The native root comes exclusively from the immutable launch handshake. Each
prompt has one captured message ID and maps its blocks to ordered native text
parts, without flattening or equal-text/echo heuristics. Native agent/model
selection remains the existing plugin's selection. No deprecated `tools` field
is sent, and no permissions/configuration are rewritten. Native UI and existing
native policy retain approvals; ACP cannot answer permission callbacks, cancel,
authenticate, configure, create/load a session, or submit images/audio/resources.

ACP prompts use synchronous native `POST /session/:id/message`, unlike the
unchanged legacy `prompt_async` plus idle path. HTTP 200, a persisted user receipt
and generic idle are not completion. A successful result requires an assistant
for the exact captured native session whose parent is the submitted message,
with a valid completed timestamp, consistent unique part identities and no native
error. Only known `stop` and `length` finishes map to `end_turn` and `max_tokens`.
Missing/foreign/ambiguous evidence, unknown finishes, content filtering and tool
continuations fail unknown, never fabricated success or `max_turn_requests`.
Native errors remain visible with native evidence. Native `/message` can join
concurrent manual work: there is no atomic manual/native idle exclusion, no
rollback guarantee, no retry and no fallback after uncertain admission.

Text and supported tool evidence are emitted as standard updates from returned
final response parts, **not live token streaming**. The complete bounded native
HTTP body is retained without JSON parse/stringify rewriting in
`_meta.nexus.opencodeNative.rawHttpBody` (or error data). Native IDs appear only in
authorized namespaced evidence, never as public target/conversation IDs. Public
RPC IDs and request metadata retain exact numeric spellings in Rust; they never
round-trip through JavaScript Number. Plugin events are received typed objects,
not raw native protocol evidence. This is mapping, not ACP-native transparency.

This initial adapter explicitly caps the entire ACP request, the actual encoded
native prompt, and the retained native HTTP body at **128 KiB each**, with at most
16 text inputs/final parts. UTF-8 bytes and JSON escaping count; the native prompt
check includes agent/model/message overhead. ACP's `/config` and, when needed,
`/config/providers` lookup bodies also have independent 128 KiB declared/streamed
byte limits, cancellation on overflow, strict UTF-8/JSON/selection-basis checks,
and the existing finite lookup timeout. Failure refuses submission, without
silently falling back to another agent/model. Explicit launch selections retain
their precedence. Only bounded strict lookups populate ACP's separate context
cache; a prior permissive legacy lookup is never reused as ACP evidence. These
ACP lookups and the synchronous native POST disable automatic redirects. Legacy
lookup, cache and telemetry behavior is unchanged and is not claimed bounded here.
This smaller profile does not claim 16 MiB input support or increase the inherited
2 MiB bridge HTTP body limit. A
native result callback is limited to 1 MiB including escaped evidence. Eight
bridge-wide operations each reserve 4 MiB before copying/parsing/serialization
(32 MiB total), including initialize, queued/dispatched work and unread results.
There are at most eight attachment scopes and 64 bridge-wide retained output
frames. Capacity failure is visible `StreamGap` or an explicit native-boundary
error, never truncation, success or silent dropping. The legacy turn queue's
existing unbounded admission is unchanged; these bounds apply to ACP only.

Revocation/close wakes readers, stops disclosure and removes undispatched owned
entries without aborting inference or killing the TUI. Dispatched occurrences
retain their reservation until exact reply, bridge/source shutdown or the existing
turn timeout; late output cannot transfer to a replacement reader. Timeout means
unknown, not proof inference ended. Attachment close joins local bookkeeping, not
native work. Attach, handoff, bind and maintenance use only cheap captured-owner
and bridge-state gates; they never issue native runtime health probes. Managed
retirement follows the existing Core health check and explicit lifecycle: a known
false operational-health result retires that exact PTY registration in place,
revokes its ACP owners and removes queued owned work. Its tombstone retains
headed presence, so retirement never enables headless fallback. Detection follows
the existing heartbeat cadence (nominally about 15 seconds with default settings),
not instantaneous physical TUI exit; false does not prove a process was killed.
Re-registering the same input creates a fresh owner without reviving old scopes.
Trusted direct bridge embeddings own notification: call the existing
`invalidate_observation_owner` to revoke existing owners, or `shutdown` to stop the
bridge permanently. There is no added watcher, probe worker or native kill.
Provider/managed and installed-mode qualification, images and complete D3 support
remain open.

### Headed terminal structured bridge (source-only text + broker approval profile)

Opted-in headed terminal bindings (such as headed Claude and Antigravity native
harnesses) can expose a harness-neutral `StructuredBridge` on the already
registered public `primary` conversation over `GET /api/v1/agents/:agentId/acp`.
Default startup policy is `deny`: trusted Core startup must explicitly set
`NEXUS_ACP_HEADED_TERMINAL=existing-native-policy` (unset or `deny` denies;
invalid values, including invalid UTF-8, panic at daemon startup like the
sibling headed ACP settings). Bound headed registrations that have not opted in
remain unsupported and never fall back to headless ACP.

Supported client-to-agent methods are `initialize`, `session/prompt` (ordered
nonempty text blocks only, capped at 16 blocks and 128 KiB total, one pending
prompt per attachment), `session/cancel`, `_nexus/session/send_queued_now`, and
(when supported by the headed binding, such as raw-PTY Claude Ctrl+B)
`_nexus/session/background_task` (both requiring Gateway `"prompt"` authority;
bindings without background-task support omit `_nexus/session/background_task`
from `sendMethods` and `initialize._meta.nexus.extensions` and refuse calls with
`-32601`). Prompt acceptance is confirmed
strictly from the harness's own native submit record (`_nexus/session/reception`
with `stage: "terminal_received"` / `"api_accepted"`), and `session/prompt`
resolves with `stopReason: "end_turn"` or `"cancelled"` only on the first
post-receipt native `turn_end` projection record for projection-based bindings.
Headed Antigravity can also settle when its transcript receipt arrives after the
projection, provided its own native invocation and Stop have already been paired.
Headed Hermes instead uses the matching processing-start and processing-complete
callbacks on its existing gateway connection. Display and transcript events do
not settle its ACP prompt, and Hermes does not advertise `session/cancel` or
`send_queued_now`. Delivery failures or unknown receipts return JSON-RPC error
`-32000`, never fabricated success or retries.
Live `session/update` frames project the daemon's existing `agent.update`
stream; a lagged or closed subscription fails the attachment with `StreamGap`.

When the daemon hook decision broker (`HookDecisionBroker`) is attached, the
bridge also forwards open and live `session/request_permission` and
`elicitation/create` requests as standard ACP v1 agent-to-client requests (with
`params.sessionId` rewritten to `"primary"`) and advertises
`_nexus/session/request_settled` in `initialize._meta.nexus.extensions`. Client
responses are correlated by one-shot `AcpRequestTicket`s and routed into the
broker's single-settlement path alongside terminal and HTTP `/acp-requests`
arbitration:
- An explicit client JSON-RPC `error` response settles the request as
  `cancelled` / `cancel`.
- A malformed `result` payload or a broker validation refusal (such as dynamic
  `requestedSchema` rejection on `elicitation/create`) is **never** coerced
  into a native cancellation: the attachment fails closed
  (`InvalidMessageKind`), the broker offer stays open and unwritten, and a
  reconnected ACP channel resnapshots the still-open offer with a fresh ticket
  (or the operator may answer via terminal/HTTP).
- Detached or durable-persistence failures fail the attachment closed with
  `StreamGap` without rearming or replaying the answer.
- External settlement (terminal, HTTP, or timeout) emits
  `_nexus/session/request_settled` and ignores any racing late client reply
  without closing the channel. Closing an ACP channel discards disclosure only
  and never dismisses open broker requests.

`GET /api/v1/sessions/:sessionId/acp-requests` and `GET /api/v1/permissions` return open requests in
`items`. An empty list means that none are open. If the Gateway cannot reach the daemon service, both
answer `503` with `{"error":{"code":"hook_decisions_unavailable","message":"..."}}`. A session socket
then sends one `acp.requests.unavailable` frame with `agentId`, `sessionId`, `runtimeId`, `status: 503`
and the same `error` object. The next `acp.requests.snapshot` ends the outage.

When the Gateway runs with `NEXUS_ACP_CONTEXT_ALIASES=1`, `structured-bridge`
channels (which do not advertise a native `descriptorSeam`) remain openable
without weakening `native-acp` fail-closed seam verification: client
`_nexus/internal/*` frames still close the channel, client
`_nexus/context/resolve` requests are validated for `"read"` authority and
refused locally with `-32003` (`"ACP context alias unavailable"`) without
forwarding to Core, and any backend `_nexus/internal/*` or `_nexus/context/*`
frames are dropped before reaching the WebSocket.

### Live ACP channel session queue extensions

All non-bootstrap live ACP channels (`GET /api/v1/agents/:agentId/acp`, both
headless and headed) support Core-owned durable queue inspection and
compare-and-set mutations pinned strictly to the channel's authenticated
`agentId`/`sessionId` binding (foreign target fields are rejected with
`-32602`):
- `_nexus/session/queue/snapshot` (Gateway `"read"` authority): params
  `{"sessionId":"primary"}`; returns the daemon's `CommandQueueSnapshot`
  enriched with live turn observation (`turnActive`, `steerCapability`,
  `observation`).
- `_nexus/session/queue/mutate` (Gateway `"prompt"` authority): params
  `{"sessionId":"primary","action":"cancel"|"edit"|"reorder"|"redirect_now","clientMutationId":"...",...}`;
  applies one idempotent compare-and-set mutation over `command_intents` and
  returns `CommandQueueMutationResponse` on success, `-32602` on invalid
  parameters, `-32003` on missing target, or `-32000` (with structured
  conflict payload in `error.data`) on revision/state conflicts.

### Optional AG-UI WebSocket ACP bridge (`NEXUS_AGUI_ACP_BRIDGE`)

By default (`NEXUS_AGUI_ACP_BRIDGE` unset or not `1`/`true`), `/api/agui/ws`
preserves its existing `/api/conversation/*` dispatch unchanged. When
`NEXUS_AGUI_ACP_BRIDGE=1` is set on the headless Gateway, bound session-lane
`queue.{cancel,edit,reorder,redirect}` and `command` (`send_now`) frames are
translated onto short-lived Core ACP channels (`_nexus/session/queue/mutate`
and `_nexus/session/send_queued_now`) using the same authorizer, binding, and
principal checks as `/api/v1/agents/:agentId/acp`. Errors fail closed without
silently falling back to legacy IPC routes.

## Gateway write path and MCP

The gateway also exposes a network MCP endpoint at `POST /api/mcp`. It uses the same gateway
Principal spine as REST bearer requests: a missing, invalid, expired, revoked, or under-scoped
bearer is rejected before MCP dispatch. The first network MCP slice exposes the Message Post tools
`dm`, `post`, `reply`, and `publish`; each requires `message:send` and writes through the same
command-intent path as `/api/v1/messages`.

```bash
curl -s http://localhost:4100/api/mcp \
  -H "authorization: Bearer $NEXUS_REST_TOKEN" \
  -H "content-type: application/json" \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/list"}'
```

Use `NEXUS_GATEWAY_URL=http://host:port pnpm --dir gateway smoke:mcp-reject` against a running
gateway to live-prove that an unauthenticated remote/network MCP connect is rejected with `401`.
When `NEXUS_GATEWAY_URL` is omitted, the smoke reads `~/.nexus/gateway.json` only after verifying
the recorded PID is alive and `/api/v1/health` is healthy.

The deployed HTTP write path for bus messages is `POST /api/v1/messages` with
`{ "to": { "verb": ... }, "body": ... }`. External HTTP clients, Lens bridges, and browser code
should use that route for Message Post writes; do not hardcode `/api/mcp` as the bus write path.

Local stdio MCP remains separate: `nexus mcp` is still the local trust-path for launched agents and
does not require a bearer token or grow bearer-token tool arguments. Any future network MCP gateway
surface must resolve the same Principal spine and project onto the same command-intent path rather
than becoming a second canonical write API.

## Errors

Errors come back as JSON with a non-2xx status. Validation failures (malformed body) are `400`.
Daemon command errors are mapped to a status and their user-facing message is passed through; a
stack is never leaked. Common mappings: invalid params -> `400`, unknown method -> `404`,
unauthorized -> `401`, forbidden -> `403`, not found -> `404`.

## Agent Session operations

Agent Session commands sit outside `/api/v1` because they act on one live harness session rather
than the Message Post bus. They require the same authenticated human Principal as the Agent Session
observe surface; local zero-login mode supplies the local operator, while remote mode requires a
valid `nexus_human` login cookie.

### `POST /api/conversation/prompt`

For a remote native ACP prompt, send `agentId`, `expectedSessionId`, `text` and a unique
`clientMessageId` (1–512 bytes). A `201` receipt with `state: "queued"` and
`admission: "written"` confirms that Nexus flushed the prompt to the program.
The answer follows separately.

If the receipt is lost, repeat the HTTP request with the same ID. Each request
opens a fresh ACP channel. A raw ACP channel still allows only one active prompt. Nexus checks
authorization again and shares the original write outcome for that caller, agent,
session, runtime and conversation. Changing the prompt under that ID is refused.
The daemon remembers up to 16,384 IDs and can discard settled entries after one
hour. After a daemon restart or a change of runtime, check history before resending.

### `POST /api/conversation/steer`

**Exact-session compatibility boundary:** daemon and Gateway HTTP requests accept
`expectedSessionId` plus stable `agentId` for prompt, steer, interrupt, compact, and queue
mutations. That opt-in rejects stale/absent bindings without revive; explicit
null/empty/partial selectors are invalid before enqueue/mutation. Existing HTTP/IPC/CLI requests that
omit it keep legacy behavior. Successful exact responses and receipts
must carry the matching actual `sessionId`; missing/foreign results return an
unconfirmed-outcome error, never the request selector echoed as evidence.
Agent-session WebSocket commands require this pair on every mutation frame and only
accept it against canonical `session.bound` metadata. The retained browser producer
waits for that binding and does not fall back to name-only HTTP while unbound.
Binding identifies transport/routing, not native admission or lifecycle exclusion.
This contract does not establish Lens carrier integration. See [composer delivery](composer-delivery.md).

Explicitly sends additional input to an active turn. What happens depends on the backend: native
Codex steer adds the text to the running turn; a backend that supports interrupt-and-send interrupts
the turn and starts a new one with the text; a backend with neither rejects the request. This route
enqueues `harness.steer`, waits for the daemon-written final result, and does not reuse the normal
`harness.prompt` boundary queue. `clientMessageId` is both carried to the runtime and used as the
command-ingress idempotency key.

```jsonc
{
  "name": "osprey",                  // required unless agentId is present
  "agentId": "a_osprey",            // optional stable target; preferred when known
  "text": "check the migration first",
  "clientMessageId": "you:3"       // optional, recommended for retry-safe clients
}
```

A successful response is status `201`:

```jsonc
{
  "ok": true,
  "result": {
    "accepted": true,
    "delivery": "steered",         // or "interrupted_and_started"
    "turnId": "turn_7"             // optional native Codex turn id
  }
}
```

`steered` means Codex accepted the text into the active turn. `interrupted_and_started` means the
backend interrupted the running turn and started a new one carrying the text. If the active Codex
turn is absent or ends before the steer lands, the route returns `409` (`ACTIVE_TURN_REQUIRED`) and a
new turn needs an explicit prompt; nothing falls back automatically (`fallback_started` is decode-only
for old clients and is never emitted). Native receipt of the text is not proof the model consumed it.
A command that is only
claimed is not acknowledged as accepted; the route waits for `done` or returns the command error or
timeout.

## Endpoints

`METHOD path` is relative to `/api/v1`. "Read" endpoints query the display view. "Write/op"
endpoints enqueue daemon command intents unless explicitly marked as not implemented.

### Health

| Method | Path | Auth | What it does |
|---|---|---|---|
| GET | `/health` | none | Liveness probe. Returns `{ "status": "ok" }`. |

### Reads

| Method | Path | What it does |
|---|---|---|
| GET | `/threads` | List threads. |
| GET | `/threads/:name/header` | Compact channel-open header: thread `topic`/`description`, last activity, members with presence, and active-runtime count resolved through durable agent identity. |
| GET | `/threads/:name/history` | A thread's message history. Query: `limit`, backward `before`, or exact forward `after` + `afterRowid` cursor (ints). For authenticated human browser sessions, returned message ids are marked delivered for that exact session. |
| GET | `/threads/:name/members` | A thread's members. |
| GET | `/dms/recency` | Same reader scope as history. Returns `{ peers: [{ name, agentId, when, messageId, fromMe }] }` newest first by milliseconds then message ID, both directions, without bodies or receipts. Older servers return 404. |
| GET | `/dms/:name/history` | The caller's DM history with one member. Query: `limit`, backward `before`, or exact forward `after` + `afterRowid` cursor (ints). For authenticated human browser sessions, returned message ids are marked delivered for that exact session. |
| GET | `/members` | The member directory. Query: `includeOffline` (`true`/`1`). |
| GET | `/search` | Search messages in your scope. Query: `q` (or `query`), `mode`, `thread`, `topic`, `with`, `since`, `limit`. |
| GET | `/topics` | List topics. |
| GET | `/notifications` | List notification audit rows plus delivered source pushes for the Pub feed. Query: `limit` (default 100, maximum 500), `before` (epoch milliseconds). |
| GET | `/routing-rules` | List standing routing rules. |
| GET | `/projects` | List project scope labels derived from registered sessions. Project is not a durable primitive. |
| GET | `/identities` | Every identity the caller may see: `{identities: [route], notChecked}`. Query: `kind`, `node`. See [Identities and routes](#identities-and-routes). |
| GET | `/identities/resolve` | What a `name`, an exact `id`, or `subject=caller`/`operator` stands for. Query: also `kind`, `node`. |
| GET | `/whoami` | Resolve a session by name. Query: `name`. `404` if no such session. The response carries the authenticated caller's exact grant strings as top-level `scopes` (`[]` when none; never inferred from tier). |
| GET | `/messages/:id` | Read a single message by id. For authenticated human browser sessions, the returned message id is marked delivered for that exact session. |
| GET | `/messages/:id/metadata` | Read a message's opaque metadata JSON bag. Missing metadata returns `{}`. |
| GET | `/sessions/:id/metadata` | Read a session's opaque metadata JSON bag. Missing metadata returns `{}`. |
| GET | `/threads/:name/metadata` | Read a thread's opaque metadata JSON bag. Missing metadata returns `{}`. |
| GET | `/agents/:id` | Read one durable agent identity and its runtime rows. `:id` may be the stable `agentId` or current name. |
| GET | `/agents/:id/metadata` | Read canonical agent metadata with a monotonic `revision` and `ETag`. `:id` may be the stable `agentId` or unambiguous current name; no live runtime is required. |
| GET | `/agents/:id/runtimes` | List runtimes for one durable agent. Query: `includeStopped`. |
| GET | `/runtimes` | Top-level runtime list for one durable agent. Query: `agent` or `name` or `agentId`, plus `includeStopped`. |
| GET | `/hooks` | Read the active message-hook generation, handlers, and manifest errors. Local paths are redacted unless the caller is Admin-tier. |
| GET | `/hooks/public-key` | Read the Gateway Ed25519 public key used to verify hook execution provenance. |
| GET | `/hooks/audit` | Read recent hook executions and pending receipts. Query: `limit` (default 100). Results and local details are redacted unless the caller is Admin-tier. |
| GET | `/capabilities` | Machine-readable REST capability list generated from the registered route table, including read routes, command-backed routes, unauthenticated producer routes, and explicit `501` gaps. |
| GET | `/openapi` | OpenAPI 3.x discovery document generated from the same route registry as `/capabilities`. |
| GET | `/sources` | List notification sources without tokens. |
| GET | `/sources/:name` | Read one notification source without its token. |

### Identities and routes

A route is `{id, kind, name, node: {id, name, local}}`. `kind` is `person`, `agent`, `thread`,
`group` or `topic`; group and topic names are their IDs. `node.id` identifies the computer and
`node.name` is only its label. `/identities/resolve` answers `200` with one of:

- `{status: "found", route, notChecked}`
- `{status: "ambiguous", choices: [route], notChecked}`: no kind and no computer is preferred.
- `{status: "not_found", notChecked}`: certain only when `notChecked` is empty.

A name may be qualified as `name@computer`. An exact ID stands for itself; the `id` parameter never
matches a name. Disabled, archived and dead identities are not matches; stopped ones are. The word
`operator` also fits the owner of this computer, whatever the owner's name is.

Linked computers contribute the agents and threads their link already shares. `notChecked` lists the
ones that could not answer, each with a `reason`: `unreachable` (only what it last shared was
searched) or `person_id_not_shared` (the name may be its owner, whose ID a link does not share).

`subject=caller` is the identity bound to the verified credential and `subject=operator` is always
the owner of this computer. A missing or second identity is an error with the code
`caller_identity_missing`, `operator_identity_missing` or `operator_identity_ambiguous`. Paired
devices, linked computers and guests get `403`.

To send to a route, `POST /messages` takes `{"to": {"verb": "route", "kind", "id", "nodeId"}}`. No
name is looked up, so a rename in between changes nothing, and a message to a person or an agent
cannot land in a thread. A group takes only a body and an idempotency key.

### Writes / ops

| Method | Path | What it does | Backend path |
|---|---|---|---|
| POST | `/notify` | Ingest an external notification. | command intent: `notification.notify` |
| POST | `/auth/operator-token` | Local-mode first-boot bootstrap for a named human operator bearer. Requires `{ "name": "...", "scopes": [...] }`; remote deployments use login + `/auth/tokens` instead. | gateway credential store |
| POST | `/auth/tokens` | Issue a scoped REST bearer + refresh token for the authenticated Principal. Remote cookie callers must include CSRF. | gateway credential store |
| POST | `/auth/tokens/refresh` | Rotate a refresh token and return a fresh access/refresh pair. | gateway credential store |
| DELETE | `/auth/tokens/:tokenId` | Revoke one REST bearer token. Remote cookie callers must include CSRF. | gateway credential store |
| POST | `/messages` | Send a message (DM / post / publish / reply, by `to`). The acknowledgement contains only the durable `messageId`; recipient expansion is implicit and daemon-owned. | command intent: `message.post.send` |
| PATCH | `/messages/:id/metadata` | Replace a message's opaque metadata bag. Body: `{ "metadata": <any JSON> }`. | command intent: `metadata.set` |
| PATCH | `/sessions/:id/metadata` | Replace a session's opaque metadata bag. Body: `{ "metadata": <any JSON> }`. | command intent: `metadata.set` |
| PATCH | `/threads/:name/metadata` | Replace a thread's opaque metadata bag. Body: `{ "metadata": <any JSON> }`. | command intent: `metadata.set` |
| PATCH | `/agents/:id/metadata` | Merge an object patch into canonical agent metadata. Optional `If-Match` / `expectedRevision` fences stale writes (`412`); `replace: true` opts into full replacement. | command intent: `metadata.set` |
| POST | `/agents` | Spawn an agent (admin). | command intent: `admin.spawn` |
| DELETE | `/agents/:id` | Remove/detach, evict, or delete an agent by stable `agentId` or current name (admin). Remove retains history, marks the resolved session offline immediately, and releases harness-native resume ownership. Query: `kill`, `evict`, `delete`. | command intent: `admin.remove` / `admin.evict` / `admin.delete` |
| POST | `/agents/:agentId/lifecycle` | Operator restart / stop / resume of one exact agent session. Human admin with `agent:lifecycle` only, checked before the body is read. Body (strict, max 4 KiB): `{ "sessionId": "...", "action": "restart" \| "stop" \| "resume" }`; `sessionId` must be a live or retained runtime of `:agentId` (`404` otherwise). Optional `Idempotency-Key`; reusing a key for a different action or session is `409`. Returns `202` `{ commandId, status, createdAt, revision, seq, sessionId }` without waiting. | command intent: `harness.restart` / `harness.stop` / `harness.revive` (`{ sessionId }`) |
| GET | `/agents/:agentId/recovery` | Operator-only exact-runtime intent/native-owner snapshot. Query: exactly one `sessionId`, no node selector. Returns `{ agentId, sessionId, revision, desired, status, resumable }`; closed desired/status enums and native ownership fences are described in [silent lifecycle](runtime-supervision.md). Same operator `agent:lifecycle` authorization as lifecycle submit (human admin or privileged agent), before target reads. | read: daemon `recoverySnapshot` |
| GET | `/agents/:agentId/lifecycle/:commandId` | Status of one lifecycle command. Query: exactly one `sessionId`. Returns `{ commandId, agentId, sessionId, action, phase, reason?, revision }`; `phase` is `queued` (pending), `stopping`/`resuming` (claimed), `stopped`/`resumed` (done), `failed` (error) or `cancelled`. `reason` appears only for a typed daemon error reason (`busy`, `draft_present`, `subagents`, `approval_pending`, `not_running`, `wait_timed_out`). `404` when the command is unknown, not a lifecycle kind, or bound to another agent/session. Same auth as submit. | read: daemon `local.lifecycle.status` (exact lifecycle kinds; `local.store.read` is refused on the split production store) |
| POST | `/agents/:id/tier` | Grant or revoke an agent's durable privilege tier (`agent` / `admin`). Human-admin gated. | command intent: `admin.grant_tier` |
| POST | `/agents/:id/access` | Grant delegated `/agent` session access. Body: `{ "principal": "...", "role": "viewer" \| "coOwner", "project": "..."? }`. | command intent: `agent.grant_access` |
| DELETE | `/agents/:id/access/:principal` | Revoke delegated `/agent` session access. Query: `project` (defaults to caller project). | command intent: `agent.revoke_access` |
| POST | `/agents/:id/owner` | Transfer managed-agent ownership. Body: `{ "owner": "...", "project": "..."? }`. | command intent: `agent.transfer_owner` |
| POST | `/agents/:id/credentials` | Create a runtime credential for a durable agent. `:id` may be `agentId` or name. | command intent: `agent.credential.create` |
| DELETE | `/agents/:id/credentials/:credentialId` | Revoke one runtime credential. | command intent: `agent.credential.revoke` |
| - | Agent policy groups | No REST route yet; use `nexus admin group assign`. | command intent: `admin.group.assign` |
| POST | `/threads` | Create a thread. | command intent: `thread.create` |
| POST | `/threads/:name/join` | Join a thread and backfill prior posts to the caller. | command intent: `thread.join` |
| POST | `/threads/:name/leave` | Leave a thread. | command intent: `thread.leave` |
| PATCH | `/threads/:name` | Rename a thread. Body: `{ "name": "new-name" }`. Admin-gated. | command intent: `thread.rename` |
| POST | `/threads/:name/archive` | Archive a thread so it no longer appears in active routing, history, or search. | command intent: `thread.archive` |
| DELETE | `/threads/:name` | Delete a thread registry and memberships while preserving durable message rows. | command intent: `thread.delete` |
| POST | `/threads/:name/members` | Add a thread member and backfill prior posts to that member. | command intent: `thread.add_member` |
| DELETE | `/threads/:name/members/:member` | Remove a thread member. | command intent: `thread.remove_member` |
| POST | `/topics/:name/subscribe` | Subscribe to a topic. | command intent: `topic.subscribe` |
| POST | `/topics/:name/unsubscribe` | Unsubscribe from a topic. | command intent: `topic.unsubscribe` |
| POST | `/status` | Set presence / pause / current work. | command intent: `presence.status` |
| POST | `/heartbeat` | Presence heartbeat (empty body). | command intent: `presence.heartbeat` |
| POST | `/inbox/consume` | Held-receive drain of your inbox. | command intent: `inbox.consume` |
| POST | `/inbox/ack` | Ack one message. | command intent: `inbox.ack` |
| POST | `/inbox/ack-threads` | Bulk-ack thread messages. | command intent: `inbox.ack_threads` |
| POST | `/register` | Register a member. | command intent: `identity.register` |
| POST | `/rename` | Rename the authenticated caller. | command intent: `identity.rename` |
| POST | `/routing-rules` | Create a standing routing rule. | not implemented (`501`) |
| POST | `/admin/channel` | Manage a topic / Pub-feed routing (admin). | command intent: `admin.channel` |
| POST | `/admin/route` | Ad-hoc one-shot forward of a notification (admin). | command intent: `admin.route` |
| POST | `/admin/monitor` | Web console event feed op (admin). | command intent: `admin.monitor` |
| POST | `/sources` | Register a notification source. | command intent: `source.register` |
| POST | `/sources/:name/enable` | Enable a notification source. | command intent: `source.enable` |
| POST | `/sources/:name/disable` | Disable a notification source. | command intent: `source.disable` |
| POST | `/sources/:name/rotate` | Rotate a notification source token. | command intent: `source.rotate` |
| DELETE | `/sources/:name` | Remove a notification source. | command intent: `source.remove` |
| POST | `/sources/:name/push` | Signed source push. | store token verification + command intent: `source.push` |
| POST | `/mcp/providers` | Register an MCP hub tool provider owned by the caller (pull transport only). | `mcp:provide` + ACL `provide`; proxied to the MCP hub |
| POST | `/mcp/providers/:id/heartbeat` | Renew the provider's lease. | `mcp:provide` + ACL `provide`, owner, local human operator or privileged agent |
| PUT | `/mcp/providers/:id/catalog` | Replace the provider's tool catalog. | `mcp:provide` + ACL `provide`, owner, local human operator or privileged agent |
| DELETE | `/mcp/providers/:id` | Unregister the provider (`204`). | `mcp:provide` + ACL `provide`, owner, local human operator or privileged agent |
| POST | `/mcp/providers/:id/invocations/poll` | Wait up to 30 s (`waitMs`) for the next tool call; `204` when none. | `mcp:provide` + ACL `provide`, owner, local human operator or privileged agent |
| POST | `/mcp/providers/:id/invocations/:requestId/result` | Answer one tool call. | `mcp:provide` + ACL `provide`, owner, local human operator or privileged agent |
| GET | `/mcp/acl` | Read the MCP ACL: `{revision, acl, isDefault}`. | operator authority + `admin:*`: local human operator (local, human, Admin tier) or privileged agent |
| PUT | `/mcp/acl` | Replace the ACL: body `{expectedRevision, acl}`; `409` on a stale revision. | operator authority + `admin:*`: local human operator (local, human, Admin tier) or privileged agent |
| GET | `/mcp/acl/effective` | Explain what one subject may do, with the deciding entry. | operator authority + `admin:*`: local human operator (local, human, Admin tier) or privileged agent |
| POST | `/mcp/acl/preview` | Who would gain or lose access under a proposed ACL or role switch; stores nothing. | operator authority + `admin:*`: local human operator (local, human, Admin tier) or privileged agent |
| GET | `/mcp/acl/audit` | ACL edits and agent role changes (`op: "role"`), newest first, with per-entry changes. | operator authority + `admin:*`: local human operator (local, human, Admin tier) or privileged agent |
| GET | `/mcp/acl/denials` | Refused MCP calls and provider requests, newest first. | operator authority + `admin:*`: local human operator (local, human, Admin tier) or privileged agent |

Conditional local recovery also uses that POST with strict `{ "sessionId": "...", "action": "recover", "expectedRevision": 7 }`. It queues `harness.recover`, keeps the same idempotency/status contract, and never clears a newer operator Stop. `expectedRevision` is accepted only for recover; schedules and memory caps remain optional operator policy. No new peer forwarding action is added.

Every `/mcp/acl` route requires a local operator: an Admin-tier Principal with `admin:*` whose
locality is local. A remote (External or Trusted) Admin bearer gets `403 forbidden`, so it cannot
edit the ACL to authorize itself. The route policy and the handler both enforce this.

Durable identity reads and runtime-credential operations are exposed through `/agents/:id` and
`/agents/:id/credentials`. The existing collection write `POST /agents` keeps its operator-facing
meaning: admin-spawn a live runtime through the daemon launch path. This preserves the current UI
contract while adding REST parity for the stable identity/runtime registry.

> **Note on `POST /routing-rules`:** standing route-rule writes are not wired end-to-end yet. The
> gateway validates the request body and returns `501 not_implemented` instead of calling a missing
> daemon method. Reads of routing rules via `GET /routing-rules` are unaffected - they hit the read
> view.

## Request / response shapes

The request bodies below are validated by Zod schemas at the gateway. Optional fields are marked.

### Agent metadata

`GET /agents/:id/metadata` returns `{ entity: "agent", id, agentId, metadata, revision, etag }`
and the same quoted numeric `ETag` header (for example `"3"`). The Gateway reads its canonical
projection and may backfill a missing metadata row from the daemon. Metadata belongs to the durable
agent, not a live terminal session; ambiguous names return `400`, so use the stable `agentId`.
A cold read returns `502` for an upstream query failure or `503` when daemon metadata queries
are unavailable; `404` is reserved for a known missing target. A usable cached result remains
available during transient backfill failure. Durable reconciliation also removes old metadata-only
orphans after a complete authoritative agent snapshot, retaining current agents and concurrent writes.

`PATCH /agents/:id/metadata` accepts an object in `metadata` and defaults to recursive JSON Merge
Patch semantics: omitted keys survive, nested objects merge, arrays/scalars replace their value,
and a `null` object member removes that key. For example,
`{ "metadata": { "lens": { "jobRole": "reviewer" } } }` preserves sibling Lens fields and other
integrations' metadata. Set `replace: true` to replace the whole metadata object intentionally.
Replacement still requires a JSON object, including on direct daemon RPC; use `{}` to clear it.
Other entities' metadata endpoints retain their existing replacement behavior.

Two agent metadata keys are protected:

- `metadata.role` is operator-only. It drives the MCP ACL `role:` subjects (the ACL reads an
  agent's role only from this key), so only operator authority (a local operator, i.e. a local,
  human, Admin-tier Principal, or since T-1296 a privileged agent) may set, change or clear it.
  Any other caller, including the agent itself (at the agent tier), another agent and a remote
  Admin, gets `403 forbidden` for a write that would change
  it: a merge that sets, alters or `null`-deletes it, or a `replace: true` that drops or alters it.
  A merge that repeats the current value, and a replace that keeps it unchanged, are allowed. Each
  successful role change is appended to the agent's `nexusAclAudit` (`{ kind: "role", from, to,
  actor, actorId, at, revision }`) in the same revision, and shows in `GET /mcp/acl/audit` as an
  `op: "role"` change.
- `metadata.nexusAclAudit` is daemon-owned: the agent's ACL and role audit trail. No metadata
  write may add, change or remove it, operators included, so a `replace: true` must carry it back
  unchanged. Read it with `GET /agents/:id/metadata`.

The daemon enforces both inside the metadata write transaction, for HTTP and local IPC callers
alike; the Gateway also refuses early with the same `403 forbidden`.

Send the last `ETag` in `If-Match`, or provide the nonnegative numeric `expectedRevision` in the
body (`expected_revision` is also accepted). Conflicting header/body revisions are `400`.
A stale revision is `412 precondition_failed` with `currentRevision`, `etag`, and the current
`ETag` header; the rejected patch changes nothing. Successful writes increment the revision and
return the updated complete object and `ETag`. Omitting the fence permits a merge into the current
object. Metadata remains integration state, not a way to change authorization or routing roles.

### `POST /messages`

The `to` field is a tagged union on `verb`:

| `to.verb` | extra field | meaning |
|---|---|---|
| `dm` | `name?`, `agentId?` | DM a member; at least one address is required |
| `post` | `thread` | post to a thread |
| `publish` | `topic` | publish to a topic |
| `reply` | (none) | reply into the current conversation (context-aware) |

Body:

```jsonc
{
  "to": { "verb": "dm", "name": "ben" },  // required (one of the four shapes above)
  "body": "rebase before you start",       // required string
  "summary": "rebase reminder",            // optional
  "mention": ["alpha"]                        // optional string[]
}
```

DMs may be addressed by name, stable `agentId`, or both. Supplying both lets the UI retain the
current display name while routing remains rename-safe; `agentId` is authoritative and a mismatched
`name` is display metadata only. ID-only DMs address unnamed agents. Thread posts (`to.verb === "post"`)
also accept an optional `expectedThreadId` to fail closed (`409 thread_identity_mismatch`) if the
thread was deleted and recreated under the same name, and an optional `autoReply` boolean. See
[Headless auto-reply](headless-auto-reply.md).

```bash
curl -s -X POST http://localhost:4100/api/v1/messages \
  -H 'content-type: application/json' \
  -H 'idempotency-key: web:dm:ben:client-uuid-1' \
  -d '{ "to": { "verb": "dm", "name": "ben" }, "body": "rebase before you start" }'
```

Returns the daemon `Ack` produced after the daemon claims the command intent and writes the bus rows
(the new message id, plus a fan-out count when relevant), status `201`.

Retry-prone clients should send an `Idempotency-Key` header, or an `idempotencyKey` string in the
JSON body. The gateway passes the key and resolved caller scope to the daemon; retries with the same
caller, Message Post command kind, and key return the original command result instead of enqueueing
a second bus write. The daemon also stores the key on the canonical Message
Post row under the sender session and returns the original `messageId` if a duplicate reaches the
bus writer directly. Keyless requests are protected by a short same-sender/same-target/body
duplicate window.

If Gateway message hooks are configured, every genuinely new logical send uses the same
`before_send` pipeline before daemon acceptance, including sends originating outside REST. Hook
metadata and signed provenance are committed with the message. An idempotent retry returns the
original message rather than running the hook again. See [Message hooks](hooks.md).

### Hook diagnostics

The hook endpoints are read-only; manifests remain local files. All three require normal Gateway
authentication except where local operator mode supplies it automatically.

```bash
curl -s http://localhost:4100/api/v1/hooks
curl -s http://localhost:4100/api/v1/hooks/public-key
curl -s 'http://localhost:4100/api/v1/hooks/audit?limit=20'
```

`GET /hooks/audit` verifies stored execution signatures against the Gateway key and includes a
`verified` boolean. Non-admin callers receive redacted entries without local command results or
paths. A missing hook service returns `503` rather than an empty registry.

### Entity metadata

Messages, sessions, threads, and agents each carry an opaque metadata JSON bag. Nexus does not
interpret the payload; integrations and launch tooling own its shape. The gateway requires an
authenticated Principal but does not require a route scope or admin tier for metadata reads/writes.
Writes still enqueue the daemon-owned `metadata.set` command, so the gateway never mutates canonical
tables directly.

```bash
curl -s -X PATCH http://localhost:4100/api/v1/messages/m_123/metadata \
  -H "authorization: Bearer $NEXUS_REST_TOKEN" \
  -H "content-type: application/json" \
  -d '{"metadata":{"externalId":"ticket-42","reviewed":true}}'

curl -s http://localhost:4100/api/v1/messages/m_123/metadata \
  -H "authorization: Bearer $NEXUS_REST_TOKEN"
```

### Scoped REST bearer tokens

`POST /auth/tokens` issues a machine REST credential only for an authenticated
Principal with both Admin tier and `admin:*` scope. The same two requirements
apply to `DELETE /auth/tokens/:tokenId`, including self-revocation. Requested
scopes must be allowed by the issuing Principal; insufficient tier or scope
returns `403` with code `forbidden`, before changing credentials.

Compatibility: an Admin-tier bearer restricted to reads can no longer mint or
revoke credentials. Tier does not override its scope restriction. Local operator
and authenticated browser principals retain their established administrative
authority; remote cookie writes still require CSRF.

Credential management never falls back to local-operator authority after an
explicit credential is rejected. If neither a valid human cookie nor a valid
bearer resolves, an explicitly supplied `nexus_human` cookie (including empty or
malformed values), or an Authorization header, returns `401 unauthorized` after
the existing CSRF checks and before mint, revoke, bootstrap or refresh changes
credentials. Remote browser-mutation CSRF rejection still returns `403` first.
Existing precedence is
unchanged: a valid cookie wins; otherwise a valid bearer retains its own scopes.
Genuinely unsigned local bootstrap and refresh-secret-only rotation remain
supported. Ordinary local-mode read behavior is unchanged.

Local bundled bridges can use `POST /auth/operator-token` during first boot to mint the same kind of
scoped bearer for the human name the operator typed. The token row stores that chosen name and
`kind=human`, so subsequent REST writes attribute to the human operator, not to a
shared bridge identity. This bootstrap route is local-mode only; remote deployments must log in and
issue tokens through `/auth/tokens`.

```jsonc
{
  "scopes": ["message:read", "message:send"], // required non-empty string[]
  "ttlMs": 900000,                            // optional access-token TTL
  "refreshTtlMs": 2592000000                  // optional refresh-family TTL
}
```

Response:

```jsonc
{
  "tokenId": "bt_...",
  "familyId": "bf_...",
  "accessToken": "nx_at_...",
  "refreshToken": "nx_rt_...",
  "expiresAt": 1780000000000,
  "refreshExpiresAt": 1782500000000,
  "scopes": ["message:read", "message:send"],
  "tier": "admin"
}
```

`POST /auth/tokens/refresh` accepts `{ "refreshToken": "nx_rt_..." }` and rotates the refresh row:
the old access token stops working and a new access/refresh pair is returned. Reusing an already
used refresh token revokes the refresh family. `DELETE /auth/tokens/:tokenId` revokes that token.
Refresh uses possession of the separate refresh secret, not authority granted by
the access bearer. Rotation preserves the original principal and scope limits;
it is not a route to expand a read token into an administrative token.

### `POST /notify`

Public v0.1 requires `NEXUS_HMAC_SECRET` on both the supervised gateway and daemon. Sign the exact
raw JSON bytes as `HMAC-SHA256(secret, "<unix-ms>.<raw-body>")`; raw-body-only signatures are not
accepted. The timestamp must be within five minutes. Missing service configuration returns
`503`; a missing, malformed, or stale signature returns `401`. Every rejection happens before
command ingress, so it creates no command, message, delivery, or notification-audit row.

```jsonc
{
  "source": "github",          // required
  "topic": "ci",               // optional
  "payload": { "run": "1234", "status": "green" }  // required; any JSON value
}
```

```bash
secret="$NEXUS_HMAC_SECRET"
ts="$(date +%s%3N)"
raw='{ "source": "github", "topic": "ci", "payload": { "status": "green" } }'
sig="$(printf '%s' "$ts.$raw" | openssl dgst -sha256 -hmac "$secret" -hex | awk '{print $2}')"
curl -s -X POST http://localhost:4100/api/v1/notify \
  -H 'content-type: application/json' \
  -H "x-nexus-timestamp: $ts" \
  -H "x-nexus-signature: sha256=$sig" \
  --data-binary "$raw"
```

Returns the verified notify result after the daemon claims and independently re-verifies the
durable command envelope, status `201`. Gateway retries reuse the command id derived from the
timestamp and signature. Daemon reclaim derives a separate deterministic bus key for Pub, routed
topic, and each routed DM, so routed agent messages/deliveries/injections remain exactly once.
The standalone notification message and audit row are observational; a daemon crash after
routing commits but before the command receipt may recreate those rows without duplicating the
routed agent delivery.

### `GET /threads`

```bash
curl -s http://localhost:4100/api/v1/threads
```

### `GET /members`

```bash
curl -s 'http://localhost:4100/api/v1/members?includeOffline=true'
```

### `GET /search`

```bash
curl -s 'http://localhost:4100/api/v1/search?q=auth%20refactor&limit=10'
# `mode` may be fts, hybrid, or semantic. Core keeps FTS; semantic returns no
# hits until the semantic-search plugin provides vector storage.
curl -s 'http://localhost:4100/api/v1/search?q=rebase&mode=hybrid&thread=backend'
# DM search requires a caller and is limited to that caller's participant pair.
curl -s 'http://localhost:4100/api/v1/search?q=credential&with=ben&since=1782980000000'
```

Unscoped REST search returns thread/topic rows plus only the authenticated caller's own DM rows.
It does not leak other participants' direct messages.

### Durable agents and runtimes

```bash
curl -s http://localhost:4100/api/v1/agents/ben
curl -s 'http://localhost:4100/api/v1/agents/ben/runtimes?includeStopped=true'
curl -s 'http://localhost:4100/api/v1/runtimes?agent=ben'
```

Create and revoke runtime credentials through the same daemon command kinds as the CLI:

```bash
curl -s -X POST http://localhost:4100/api/v1/agents/ben/credentials \
  -H 'content-type: application/json' \
  -d '{ "label": "headed laptop", "scopes": ["runtime:register"] }'

curl -s -X DELETE http://localhost:4100/api/v1/agents/ben/credentials/cred_...
```

Owners and co-owners can delegate managed `/agent` session observation without changing ownership:

```bash
curl -s -X POST http://localhost:4100/api/v1/agents/ben/access \
  -H 'content-type: application/json' \
  -d '{ "principal": "alice", "role": "viewer" }'

curl -s -X DELETE 'http://localhost:4100/api/v1/agents/ben/access/alice'
```

`POST /register` accepts the durable runtime binding fields from the shared contract:
`agentId` and `runtimeCredential`. Client-key-only registration is also a supported runtime shape
when the caller does not bind a durable agent identity.

### Discovery

```bash
curl -s http://localhost:4100/api/v1/capabilities
curl -s http://localhost:4100/api/v1/openapi
```

The discovery endpoints expose the REST spine currently available at the gateway. The router's
`/api/v1` route registry is the source of truth for both request dispatch and discovery metadata:
each route carries its read or command projection in the row that registers the handler. OpenAPI is
generated from that registry and groups every method under the same path, so same-path endpoints
such as `GET`/`DELETE /agents/:id` or `PATCH`/`DELETE /threads/:name` remain visible instead of one
method overwriting another. Edge-owned bearer-token routes handled before the pure router remain
documented here separately from the route-registry projection.

### `GET /threads/:name/history`

Rows include `cursor: { createdAt, rowid }`. Pass both fields back as `after` and
`afterRowid` to resume strictly after that row, including when multiple messages
share one millisecond. Omitting `after` returns the latest bounded page in
chronological order.

```bash
curl -s 'http://localhost:4100/api/v1/threads/backend/history?limit=50'
curl -s 'http://localhost:4100/api/v1/threads/backend/history?limit=50&after=1783947000000&afterRowid=42'
```

### `GET /dms/:name/history`

Returns the caller's direct-message history with `:name`. The web console uses this to hydrate a
DM pane from the daemon-backed Message Post store before it live-tails new committed messages.
It uses the same exact `after` + `afterRowid` forward cursor as thread history. The browser does not
write or read a second conversation-message cache.
DM rows are matched by the real Message Post participant pair (`from_name`/`to_name`), not by a
synthetic thread id.

```bash
curl -s 'http://localhost:4100/api/v1/dms/ben/history?limit=50'
```

### Observe stream transport behavior

Gateway Message Post observers for the same canonical thread, topic, or DM target share one
process-level daemon event relay; project metadata does not partition that relay. Subscriber cursors are
independent and advance only after the corresponding response accepts an event. SSE observe routes
send comment heartbeats while idle, pause their upstream Message Post or Agent Session source when
the response is backpressured, and resume from the last accepted cursor. These mechanics do not
change the public event envelope or the REST/WebSocket route shapes.

### Notification sources

Source reads are daemon-owned projections and never include the secret token:

```bash
curl -s http://localhost:4100/api/v1/sources
curl -s http://localhost:4100/api/v1/sources/github-ci
```

Source management writes enqueue daemon commands:

```jsonc
{ "name": "github-ci", "topic": "builds" }  // POST /sources; topic optional
```

```bash
curl -s -X POST http://localhost:4100/api/v1/sources \
  -H 'content-type: application/json' \
  -d '{ "name": "github-ci", "topic": "builds" }'

curl -s -X POST http://localhost:4100/api/v1/sources/github-ci/rotate
```

`POST /sources/:name/push` verifies the producer HMAC in the gateway using the stored source token,
then enqueues `source.push` as a source Principal for the daemon:

```bash
raw='{"summary":"Deploy started","body":"web v1.4.2 -> prod","meta":{"service":"web"}}'
ts="$(date +%s%3N)"
sig="sha256=$(printf '%s.%s' "$ts" "$raw" | openssl dgst -sha256 -hmac "$SOURCE_TOKEN" -hex | awk '{print $2}')"

curl -s -X POST http://localhost:4100/api/v1/sources/github-ci/push \
  -H 'content-type: application/json' \
  -H "x-nexus-timestamp: $ts" \
  -H "x-nexus-signature: $sig" \
  -d "$raw"
```

Accepted source pushes return `{ topic, messageId, queuedTo }`; `queuedTo` counts committed
recipient rows and does not claim model delivery. The HMAC timestamp and signature form a stable
command key which the daemon carries into the canonical topic publish. Reclaiming the same command
after a commit-before-receipt crash therefore returns the original `messageId` and never creates a
second delivery or automatic harness injection. Those canonical Message Post topic rows are
projected by `GET /notifications` into the Pub feed shape, including the source name, topic, and
recipients woken from
`in_flight`, so `/pub` reflects real signed pushes rather than only notification-audit rows.
The optional `before` cursor is applied independently to both backing sources and each source is
limited before the newest-first merge, keeping one page bounded even when either table is large.
The daemon computes the wake set from those committed delivery rows, not from a later subscription
snapshot. Offline resumable agent subscribers are revived after commit. A transient bootstrap failure before
native injection is retried: the first two non-dead failures are retained and re-driven, the third
settles the delivery. Dead or missing runtimes settle immediately to terminal `target_dead` /
`target_unreachable`. Once terminal, a delivery is not retried unless an operator explicitly requeues
it, and attempted native input is never replayed.

### MCP hub providers and tools

The Gateway proxies the per-machine MCP hub so SDK clients that talk only to the Gateway can
provide and call hub tools. The Gateway finds the hub from `$NEXUS_HOME/mcp-hub/hub.json` (or
`NEXUS_MCP_HUB_URL` plus `NEXUS_MCP_HUB_ADMIN_TOKEN_FILE`, loopback `http://` only); without a
running hub these routes answer `503` (`504` on a hub timeout).

- Access is scope AND ACL. `mcp:call` (hub tools on `/api/mcp`) and `mcp:provide` (the
  `/mcp/providers` routes) cap what a credential may ever do; operator credentials carry both,
  a REST bearer only when issued with them. The MCP access-control list below then decides
  which tools a Principal may list and call and which providers it may serve.
- A provider belongs to the Principal that registered it. Any other caller, an Admin-tier agent
  included, gets `403` on its routes and `409` when registering an id another Principal holds
  live; only a local human operator or a privileged agent (T-1296) may act on or take over
  another Principal's provider. The
  register response omits the hub's provider token, which the Gateway keeps.
- `/api/mcp` `tools/list` returns the Gateway's own bus tools plus the hub tools (named
  `<provider>__<tool>`) the caller may `list`. `tools/call` of a hub tool the caller may not
  `call` answers a tool result with `isError: true` and `not allowed to call <name>`, before any
  hub contact; allowed calls go to the hub as the caller's verified identity, with JSON-RPC
  errors passed through. A provider route the ACL refuses answers `403`
  (`not allowed to provide '<id>'`) before any hub contact.

#### MCP access-control list

One Gateway-owned document, read on every request, so an edit or a role switch applies to the
next call:

```json
{
  "version": 1,
  "groups": { "reviewers": ["agent:a_123", "principal:h_abc"] },
  "entries": [
    { "subject": "group:@local-agents", "resource": "*", "actions": ["list", "call"] },
    { "subject": "group:@operators", "resource": "*", "actions": ["list", "call", "provide"] },
    { "subject": "role:builder", "resource": "demo", "actions": ["provide"], "note": "builders serve demo" },
    { "subject": "agent:a_123", "resource": "demo__delete", "actions": ["call"], "effect": "deny" }
  ]
}
```

- `subject`: `agent:<agentId>` (stable `a_*` id), `principal:<principalId>`, `role:<roleId>`
  (the agent's current `metadata.role`, a plain string; local agents only), `group:<name>` from
  `groups` (members are `agent:`/`principal:` only), or a built-in group:
  `group:@local-agents` (every local agent) and `group:@operators` (every local Admin-tier
  Principal, including the local operator). Built-ins cannot be redefined and there is no bare
  `*` subject. Built-in groups and roles never cover a remote Principal: it is allowed only by an
  entry that names it or a user group that lists it.
- `resource`: `*`; `<provider>` (the provider and all its tools); `<prefix>*` (providers whose
  id starts with the prefix, and their tools); `<provider>__*` (all tools of that provider);
  `<provider>__<tool>`. `provide` applies to provider resources only.
- `actions`: any of `list`, `call`, `provide`. `effect`: `allow` (default) or `deny`.
- Decision: among the entries that match the caller, resource and action, explicit
  `agent:`/`principal:` entries decide first, then `role:` entries, then `group:` entries; the
  first of those tiers with any match decides, and inside it a deny beats an allow. No match is a
  deny. A per-agent entry therefore overrides a role, and a role overrides a group.
- Limits: at most 1000 entries, 100 groups, 500 members per group, 500-character notes; unknown
  fields are rejected. A `400` names the failing path, e.g. `acl.entries.2.subject`.
- With no ACL stored, the document above without the last two entries is enforced and
  returned with `revision: 0` and `isDefault: true`: local agents may list and call, only
  operators may provide.

The `/mcp/acl` routes need Admin tier and `admin:*`:

- `GET /mcp/acl` → `{revision, acl, isDefault}`. `PUT /mcp/acl` with
  `{expectedRevision, acl}` → `{revision, acl, changes}`; `409 revision_conflict` (with
  `currentRevision`) when the stored revision differs.
- `GET /mcp/acl/effective?subject=agent:<id>|principal:<id>` explains one subject. Optional
  `kind`, `locality`, `tier` describe it (defaults are reported in `assumed`: kind `agent` for
  `agent:` and `human` for `principal:`, locality `local`, tier `agent`); `role=` overrides the
  role read from metadata (`role=` empty means none). The answer lists the subject's `groups`,
  matching `entries`, the allowed and denied resources per action, and `decisions` for each
  concrete provider and tool (from the entries, the optional `resource=` and the hub's current
  tools), each with `decision`, `decidedBy` (`{tier, subject, entryIndex, effect, label}` or
  `null` for the default deny) and `considered` (every matching entry in evaluation order, each
  with a short `label` such as `deny by role builder (entry 4)`). Group entries of the seeded
  default report tier `default`. With the hub reachable it adds `tools: {list, call}`; otherwise
  `hub: "unavailable"`. With `resource=` and `action=` it answers that one decision:
  `{decision, decidedBy, considered}`.
- `POST /mcp/acl/preview` with `{acl?, roles?: {"<agentId>": "<roleId>" | null}}` (at least
  one) compares the current state with the proposed document and/or role switches for every
  known local agent and every hub provider and tool (`basis: "hub"`), or every concrete resource
  named in either document when the hub is unavailable (`basis: "acl"`). It answers
  `{changes: [{subject, resource, action, from, to}], counts: {losing, gaining}, truncated}` and
  stores nothing; work is capped (2000 agents, 20000 agent-resource pairs).
- `GET /mcp/acl/audit?limit=` (default 50, max 500) lists edits newest first as
  `{revision, actor, at, changes}`; `includeDoc=true` adds the full document. Each successful
  PUT writes exactly one audit row in the same transaction as the edit; refused edits write none.
- `GET /mcp/acl/denials?limit=&subject=` lists refused hub tool calls and provider requests
  newest first as `{at, subject, resource, action, reason, decidedBy}` with `reason` `scope`,
  `acl` or `owner`. `tools/list` filtering is not logged. The newest 10000 rows are kept.

### Other common bodies

`POST /register`:

```jsonc
{
  "name": "ben",                 // required
  "harness": "claude",           // required: claude | codex | opencode | hermes | pi | other
  "harnessSessionId": "hs_ben",  // required
  "project": "default",          // required
  "clientKey": "ck_ben",         // required
  "tier": "agent",               // required: agent | admin (the tier enum)
  "kind": "agent",               // optional: agent | app
  "role": "lead",                // optional
  "cwd": "/path"                 // optional
}
```

`POST /threads`:

```jsonc
{ "name": "backend", "members": ["alpha", "dylan"] }   // members optional
```

`POST /status`:

```jsonc
{ "state": "paused", "work": "compacting" }          // both optional; state: active|busy|paused
```

`POST /topics/:name/subscribe`:

```jsonc
{ "group": "workers" }                               // optional
```

`POST /inbox/consume`:

```jsonc
{ "timeoutMs": 5000, "max": 10 }                     // both optional
```

`POST /inbox/ack`:

```jsonc
{ "messageId": "n_01" }                              // required
```

`POST /inbox/ack-threads`:

```jsonc
{ "messageIds": ["n_02", "n_03"] }                   // required
```

`POST /agents` (admin spawn):

```jsonc
{
  "kind": "codex",
  "name": "dylan",
  "cwd": "/repo",
  "headless": true,
  "initialPrompt": "Review the changes in <var.cwd>.",
  "autoReply": "humans"
}
// kind required; the rest optional
```

The supported request fields are exactly `kind`, `name`, `cwd`, `headless`, `initialPrompt`, and
`autoReply`. `autoReply` accepts `"off" | "humans" | "all"` (headless ACP defaults to `"humans"`,
headed defaults to `"off"`; see [Headless auto-reply](headless-auto-reply.md)).
`kind` is a harness id; `name`, when supplied, is a nonempty string, and `cwd` is a string.
`headless` must be a boolean: `true` requests the daemon's headless runner, while `false` requests
a headed launch. If omitted, the Gateway leaves it absent and the daemon defaults to `false`.
`initialPrompt` must be a string and is forwarded unchanged, including empty strings and whitespace;
if omitted, it stays absent. It is the fresh-launch boot prompt template: the daemon expands
`<var.*>` after allocating identity/runtime and rejects it on resume/reuse paths. The Gateway
submits one `admin.spawn` command with these options and the authenticated caller, without a
separate prompt send, launch-mode fallback, or retry. Harness/platform launch support remains the
daemon's responsibility.

Existing callers supplying only `kind`, `name`, and `cwd` retain their behavior. Older Gateways
without these launch-option fields reject them; clients must not silently drop them or retry in
another mode. Unknown keys and invalid field types (including `null`) return HTTP 400 before
command submission. Authentication and admin authorization are unchanged.

This spawns a runtime. It does not call `agent.create`; the daemon creates or reuses the durable
identity behind the launch/spawn path. Project and display-role labels are consumer affordances,
not transport identity. Store them as opaque consumer metadata through
`PATCH /agents/:id/metadata` (for example under a consumer-owned `lens` key); they are neither
accepted by this request nor promoted by `GET /agents/:id`.

`POST /admin/channel`:

```jsonc
{ "op": "create", "topic": "ci", "source": "github" }  // op + topic required; source optional
```

`POST /admin/route` (ad-hoc forward):

```jsonc
{ "notif": "n_01", "to": "ben" }                     // both required
```

`POST /admin/monitor`:

```jsonc
{ "follow": true, "scope": "backend" }               // follow required; scope optional
```

`POST /routing-rules` (standing rule; see the note above about end-to-end wiring):

```jsonc
{ "source": "github", "to": "ben" }   // `to` required; at least one of `source`/`topic`
```

## Agent memory settings

`GET /api/v1/admin/settings/agent-memory` and `PUT /api/v1/admin/settings/agent-memory` read and
update global, per-harness, and per-agent memory/task limits (`MemoryHigh` / `MemoryMax` /
`TasksMax`) and launch environment variables (such as `GOMEMLIMIT` / `agyGoMemLimit` and `GOGC`
for `agy`). Focused per-agent endpoints manage a single canonical `agentId`:

- `GET /api/v1/admin/settings/agent-memory/agents/:agentId` — read `{ agentId, harness?, override, effective, global, applyPolicy, appliesToNewLaunchesOnly }`
- `PUT /api/v1/admin/settings/agent-memory/agents/:agentId` — save a per-agent override (`{ mode: "inherit" | "custom" | "none", memoryHigh?, memoryMax?, tasksMax?, agyGoMemLimit?, env? }`)
- `DELETE /api/v1/admin/settings/agent-memory/agents/:agentId` — remove the per-agent override (resetting to `"inherit"`)

- **Auth:** all `GET`, `PUT`, and `DELETE` routes require `Tier.Admin` and the `admin:*` scope;
  remote cookie-backed `PUT` and `DELETE` requests also require the `x-nexus-csrf` header matching
  the `nexus_csrf` cookie. The daemon IPC handlers (`local.settings.agentMemory.get`,
  `local.settings.agentMemory.set`, `local.settings.agentMemory.getAgent`,
  `local.settings.agentMemory.setAgent`, and `local.settings.agentMemory.deleteAgent`)
  independently require local operator authority.
- **Storage & precedence:** defaults come from `nexus.toml` (`[agent_memory]`) overlaid by an
  atomically persisted `$NEXUS_HOME/agent-memory.json` (`0600` on Unix; atomic `MoveFileExW`
  replacement on Windows). Effective settings resolve in order
  `global < harnesses.<harness> < agents.<agentId>`, with env maps merged key-by-key.
- **Per-agent modes:**
  - `"inherit"`: use global/harness defaults; saving `"inherit"` or calling `DELETE` removes the
    stored entry from `agents` so `agent-memory.json` stays tidy.
  - `"custom"`: override `memoryHigh`, `memoryMax`, `tasksMax`, `agyGoMemLimit`, and/or `env`
    (omitted or `null` fields inherit from harness/global; effective `memoryHigh <= memoryMax` is
    validated). Legacy overrides without an explicit `mode` field continue to resolve as `"custom"`.
  - `"none"`: explicitly disables `MemoryHigh`, `MemoryMax`, `TasksMax`, and `GOMEMLIMIT`
    (including unsetting inherited `GOMEMLIMIT`) for that agent even when global or harness defaults
    are configured.
- **Defaults:** `global.memoryHigh = "2G"`, `global.memoryMax = "3G"`, `global.tasksMax` unset, and
  `harnesses.agy.env = { "GOMEMLIMIT": "1500MiB", "GOGC": "50" }`.
- **Unit grammar & normalization:**
  - Systemd scope limits (`memoryHigh` / `memoryMax`) accept `"infinity"`, plain decimal bytes
    (`>= 16777216`), or positive numbers (up to 3 fractional digits) with `K`/`M`/`G`/`T` or
    `KiB`/`MiB`/`GiB`/`TiB`. Accepted finite limits are normalized to canonical decimal byte counts
    when emitting `systemd-run --property=MemoryHigh=...` / `MemoryMax=...` (so IEC spellings such
    as `1500MiB` or `2.25TiB` work on systemd v249+ `parse_size`).
  - `tasksMax` accepts positive integers `1..=1_000_000` and emits `--property=TasksMax=<n>`.
  - `agyGoMemLimit` uses Go's `GOMEMLIMIT` (`runtime/string.go::parseByteCount`) grammar strictly:
    non-empty ASCII integer bytes (`^\d+(B|KiB|MiB|GiB|TiB)?$`) with strictly case-sensitive unit
    suffixes (`""`, `B`, `KiB`, `MiB`, `GiB`, `TiB`), bounded to Go's positive signed 64-bit
    integer range (`1..=9223372036854775807`, i.e. `1..=i64::MAX`). Systemd-only suffixes (`2G`,
    `2048MB`, `2GB`, `512K`, `512M`, `1T`, `100%`, `8EiB`), fractional counts (`1.5GiB`), zero (`0`,
    `0B`), negative values (`-1GiB`), `"infinity"`, and signed 64-bit overflow are rejected.
  - Emitted `GOMEMLIMIT` for `agy` launches is normalized to canonical Go byte syntax `<bytes>B`
    (e.g. `"1500MiB"` → `"1572864000B"`, `"3GiB"` → `"3221225472B"`), while other non-reserved
    launch env entries (such as `GOGC`) are passed raw to the harness. Reserved
    Nexus/system/harness-home env keys and invalid `agentId` values (`^[a-zA-Z0-9_-]{1,256}$`) are
    rejected with `400 bad_request`.
- **Application policy (`applyPolicy: "next_natural_restart"`):** saving settings never kills or
  restarts live agents. Updated env and scope limits take effect on each agent's next launch,
  resume, or supervised restart; surviving adopted scopes keep their original cgroup limits until
  their next natural restart.
- **Transport & platform boundary:** configured launch env is injected on all transports (headed
  `nexus-mux`, `codex app-server`, OpenCode plugin, Hermes gateway, and headless ACP) on all
  platforms. Transient systemd scope `MemoryHigh`/`MemoryMax`/`TasksMax` limits are enforced on
  Linux when `systemd-run --user --scope` is available and `NEXUS_NO_SYSTEMD_SCOPE` is not `"1"`
  across headed `nexus-mux` hosts, `codex app-server` owners, and headless ACP owners; non-Linux
  platforms, environments without a user systemd manager, and `NEXUS_NO_SYSTEMD_SCOPE=1` fall back
  cleanly to direct spawn (env-only).

Example `GET /api/v1/admin/settings/agent-memory` response:

```json
{
  "defaults": {
    "memoryHigh": "2G",
    "memoryMax": "3G",
    "harnesses": {
      "agy": {
        "env": { "GOMEMLIMIT": "1500MiB", "GOGC": "50" }
      }
    }
  },
  "global": { "memoryHigh": "2G", "memoryMax": "3G" },
  "harnesses": {
    "agy": {
      "env": { "GOMEMLIMIT": "1500MiB", "GOGC": "50" }
    }
  },
  "agents": {},
  "applyPolicy": "next_natural_restart"
}
```

Example `GET /api/v1/admin/settings/agent-memory/agents/a_quartz` response:

```json
{
  "agentId": "a_quartz",
  "harness": "agy",
  "override": {
    "mode": "custom",
    "memoryHigh": "4G",
    "memoryMax": "6G",
    "tasksMax": 512
  },
  "effective": {
    "mode": "custom",
    "memoryHigh": "4G",
    "memoryMax": "6G",
    "tasksMax": 512,
    "agyGoMemLimit": "1500MiB",
    "env": { "GOMEMLIMIT": "1572864000B", "GOGC": "50" }
  },
  "global": { "memoryHigh": "2G", "memoryMax": "3G" },
  "applyPolicy": "next_natural_restart",
  "appliesToNewLaunchesOnly": true
}
```

## See also

- [cli.md](cli.md) - the same capabilities from the `nexus` CLI.
- [architecture.md](architecture.md) - how the gateway and daemon relate.

## Lens store batches

This store is out of use. Nexus does not open it, and every call below answers `404 not_available`.
The description stays until the code is removed.

Paired devices with `read`, `message` or `operate` may use
`POST /api/v1/lens/store/read` and `GET /api/v1/lens/store/changes`.
Only `message` or `operate` permits a batch write. Missing grants return 403.
Receipt lookup remains unavailable to paired devices.

An authorized Lens client can submit a guarded batch through
`POST /api/v1/lens/store/batch` or the equivalent `lens.store.batch` query.
For each insert or upsert, supply either a single `row` or a nonempty ordered
`rows` array. All rows in the operation share a table and conflict columns.
The transaction accepts up to 64 operations and 2,000 inserted or upserted
rows in total. Each operation has one aggregate `expectChanges` check and
returns one count in `operationChanges`. An invalid row, failed guard or
constraint failure rolls back the entire batch. Retry the original payload
and mutation ID unchanged. Older daemons require a single row and reject
a rows-only insert or upsert.

### Lens entry attachments

Insert `comment_entry_attachments` rows after the associated `comment_entries`
row in the same guarded batch. Read by `entry_id` in ascending `number` order
(positive integer). Each row holds an opaque `attachment_id` and a snapshot
of `name`, `type` and `size` (nonnegative bytes). The attachment service
owns the files, their lifecycle and the queue. The entry stores no paths or
transfer state. Rows cannot be updated. Deleting an entry removes its
references without deleting files.

### Lens file identities

For the first file discussion, insert a row into `file_identities` in
the same guarded batch as the thread and its anchor. Supply an opaque
`file_id` (`file_` followed by 32 lowercase hexadecimal digits), nullable
`project_id`, display `path`, host-normalized `location` and `revision` 1.
The file ID is the thread subject key and the reference in file anchors,
baselines, changes and owners. A project can have only one active identity
at a given location. Different projects may each hold their own identity
there. A file with a null project must be the sole identity at its location.
These constraints also apply to upserts and renames.

An attached file without a project can be adopted once. Update its null
project ID to the selected project without changing the path or location,
guarding the file ID and previous revision and incrementing the revision
by one. A concurrent creator that loses an insert race can read the
winning identity.

For a confirmed rename, filter the update by file ID and prior revision,
require one changed row, update the display path and lookup location, and
increment the revision once. A guard that changes no values retains the
revision. A move to another project clears both location fields and
increments the revision on the old identity. The ID and any assigned project
are permanent. Reusing a vacated location requires a new identity.

The embedded store refuses the unreleased path-based file schema on open.
It does not convert old discussions or import local file history.
