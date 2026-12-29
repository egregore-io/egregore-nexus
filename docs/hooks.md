# Message hooks

[← Nexus docs](README.md)

There are two ways to listen. Hook files are local programs that Nexus Gateway runs; they are
described first. Plugins name their hooks in their manifest and are told by Nexus itself, also
while the Gateway is off; see [Hooks for plugins](#hooks-for-plugins).

A hook file receives one versioned JSON document on standard input and must return one JSON object
on standard output. The same protocol works with shell scripts, JavaScript, Python, or a native
executable.

Hook files have three events:

- `before_send` runs before Nexus accepts a new logical message. It may change message text,
  summary, mentions, developer metadata, or delivery timing, and it may reject the send.
- `after_receipt` runs after Nexus has accepted the message and assigned its canonical message ID.
  It may add metadata or perform a local side effect, but it cannot change the accepted message.
- `before_auto_reply` runs in Gateway before the daemon dispatches an automatic reply from a
  completed headless ACP turn (`allow`, `veto`, or `rewrite`). See
  [Headless auto-reply](headless-auto-reply.md).

> **Capability truth:** read `GET /api/v1/capabilities` and inspect
> `protocol.surfaces.hooks`. Its `events` list is generated from the same registry that validates
> hook manifests, so clients should not infer support from documentation or version strings.

The Gateway runs hook files, the daemon does not. Token deltas, model-text streams, and terminal
bytes do not enter this hook pipeline.

## Quick start

Hook manifests and programs live under `$NEXUS_HOME/gateway/hooks.d`, which defaults to
`~/.nexus/gateway/hooks.d`. This shell example adds metadata to every new message:

```bash
HOOK_DIR="${NEXUS_HOME:-$HOME/.nexus}/gateway/hooks.d"
mkdir -p "$HOOK_DIR"

cat >"$HOOK_DIR/add-origin.sh" <<'SH'
#!/usr/bin/env sh
set -eu
cat >/dev/null
printf '%s\n' '{"metadata":{"processedBy":"shell"}}'
SH
chmod 700 "$HOOK_DIR/add-origin.sh"

cat >"$HOOK_DIR/010-add-origin.toml" <<'TOML'
version = 1
id = "add-origin"
event = "before_send"
order = 10
timeout_ms = 1000
on_failure = "continue"
enabled = true

[handler]
kind = "local"
entry = "add-origin.sh"
entrypoint = "main"
run = ["sh", "{entry}"]
pass_env = []
TOML

nexus gateway start
nexus gateway hooks list
```

Gateway watches the directory and atomically activates a complete valid snapshot. A bad manifest
does not partially replace the last good generation; inspect the retained generation and errors
with `nexus gateway hooks list --json`.

## JavaScript example

This `before_send` program prefixes the body and chooses `yield_turn` delivery:

```javascript
#!/usr/bin/env node

let input = "";
for await (const chunk of process.stdin) input += chunk;
const invocation = JSON.parse(input);

process.stdout.write(JSON.stringify({
  message: { body: `[reviewed] ${invocation.message.body}` },
  metadata: { review: { hook: invocation.handler.hookId } },
  timing: "yield_turn"
}));
```

Save it as `review.mjs`, then use this handler table in a `before_send` manifest:

```toml
[handler]
kind = "local"
entry = "review.mjs"
entrypoint = "main"
run = ["node", "{entry}"]
pass_env = []
```

## Python example

This `after_receipt` program records the canonical message ID in metadata:

```python
#!/usr/bin/env python3

import json
import sys

invocation = json.load(sys.stdin)
json.dump(
    {"metadata": {"receiptObserved": invocation["receipt"]["messageId"]}},
    sys.stdout,
    separators=(",", ":"),
)
```

Save it as `receipt.py` and register it with:

```toml
version = 1
id = "record-receipt"
event = "after_receipt"
order = 20
timeout_ms = 1000
on_failure = "continue"

[handler]
kind = "local"
entry = "receipt.py"
entrypoint = "main"
run = ["python3", "{entry}"]
pass_env = []
```

## Manifest reference

| Field | Required | Meaning |
|---|---:|---|
| `version` | yes | Manifest version. Accepts `1`. |
| `id` | yes | Unique ID matching `[a-z0-9][a-z0-9._-]{0,63}`. |
| `event` | yes | `before_send`, `after_receipt`, or `before_auto_reply`. |
| `order` | no | Numeric pipeline order, default `0`. Equal values sort by hook ID. |
| `timeout_ms` | no | Wall-clock deadline, default `1000`; allowed range `1..30000`. |
| `on_failure` | no | `continue` or `reject`, default `continue`. `reject` is valid only for `before_send` and `before_auto_reply`. |
| `enabled` | no | Whether the hook participates, default `true`. |
| `handler.kind` | yes | `local`. |
| `handler.entry` | yes | Regular, non-symlink file resolved relative to the manifest. |
| `handler.entrypoint` | no | Logical function/command name recorded in provenance, default `main`. |
| `handler.run` | yes | Non-empty argv array. Every `{entry}` token expands to the resolved entry path. |
| `handler.pass_env` | no | Explicit additional environment names to inherit, default `[]`. |

`run` is executed directly with no implicit shell. Use `run = ["sh", "{entry}"]` when shell
interpretation is intentional. The child receives a minimal platform environment plus
`NEXUS_HOOK_PROTOCOL`, `NEXUS_HOOK_ID`, `NEXUS_HOOK_EVENT`, `NEXUS_HOOK_INVOCATION_ID`,
`NEXUS_HOOK_ENTRYPOINT`, and `NEXUS_HOOK_MANIFEST`.

## JSON protocol

Every invocation uses `protocol: "nexus.hooks/v1"`. A representative `before_send` input is:

```json
{
  "protocol": "nexus.hooks/v1",
  "invocationId": "hi_...",
  "event": "before_send",
  "handler": {
    "hookId": "review",
    "entrypoint": "main",
    "runtime": "node"
  },
  "executedBy": [],
  "evaluationId": "he_...",
  "messageId": "m_...",
  "message": {
    "sender": { "agentId": "a_...", "name": "fixture-sender" },
    "target": { "verb": "post", "thread": "release" },
    "body": "ship it",
    "mention": [],
    "metadata": {}
  }
}
```

The optional `messageId` is the daemon's preallocated canonical ID for this evaluation. A
`before_send` result accepts only these fields:

```json
{
  "action": "continue",
  "message": {
    "body": "modified text",
    "summary": "optional summary",
    "mention": ["fable"]
  },
  "metadata": { "reviewed": true },
  "timing": "yield_turn"
}
```

Every field is optional; omitted `action` means `continue`. `message` is a patch and may contain
only `body`, `summary`, and `mention`. A `null` summary removes it. Metadata recursively merges,
later hooks win on collisions, and `_nexus` is reserved for Gateway provenance. Sender, target,
routing verb, message ID, and idempotency identity are immutable. To reject before acceptance,
return `{ "action": "reject", "metadata": { ... } }`.

An `after_receipt` invocation also contains:

```json
{
  "receipt": { "messageId": "m_..." }
}
```

When the message is a reply, `message.answers` lists the IDs of the messages it answers.

Its result may contain only `{ "metadata": { ... } }`. Logs belong on standard error. Empty,
extra, or malformed standard output, unknown fields, forbidden mutations, non-zero exit, timeout,
and resource-limit violations are hook failures.

A `before_auto_reply` invocation carries `agentId`, `sessionId`, `origin`, `scope`, `target`,
`draftText`, and `triggeringMessageIds`. Its result accepts `{ "action": "allow" | "veto" | "rewrite", "text": "..." }`.
Returning `veto`, empty/whitespace `rewrite` text, or failing when `on_failure = "reject"`
suppresses that origin's auto-reply.

## Delivery timing

A `before_send` hook may choose one policy:

- `interrupt` — deliver immediately. Nexus uses native steer when supported, otherwise an atomic
  interrupt-and-send capability. It returns a typed error rather than silently changing meaning
  when neither is available.
- `yield_turn` — deliver at the earliest authoritative yield exposed by the harness. If there is no
  unambiguous intermediate yield, Nexus waits for terminal turn completion.
- `after_tool_loop` — wait through the model/tool sequence and deliver only after the final model
  turn completes.

An idle target starts normally for all three policies. Nexus relies on normalized harness
capabilities and completion events, never UI presence, elapsed time, or inferred tool counts. If no
hook selects a timing, the normal Nexus default remains in effect.

## Failure and availability behavior

`on_failure = "continue"` records the failed execution and continues from the last valid message
state. `on_failure = "reject"` rejects a `before_send` before canonical acceptance. An intentional
`action: "reject"` always rejects regardless of the manifest failure policy.

The daemon's Gateway availability mode is configured at startup:

```bash
# Default: sends continue without hook evaluation while Gateway is unavailable.
NEXUS_HOOK_GATEWAY_MODE=optional nexus daemon start

# Mandatory policy boundary: new sends fail while a hook-capable Gateway is unavailable.
NEXUS_HOOK_GATEWAY_MODE=required nexus daemon start
```

This is a transport setting, not a per-message field. `after_receipt` never blocks recipient
delivery. When Gateway returns, accepted-message projection replay resumes receipt processing.

For `before_send`, the optional Gateway deadline starts at two seconds. A connected Gateway
can advertise a longer budget, up to eight seconds, subject to the remaining hook chain time.
If the Gateway advertises an enabled `on_failure = "reject"` hook, a timeout, disconnect
during evaluation or full request queue blocks the send even in optional mode. The daemon
discards the pending request when the chain deadline expires. A late reply cannot change the decision.

If the Gateway cannot write its audit record, it logs a warning and still applies the hook
decision. The audit history may be incomplete. Conflicting evaluation or invocation identities
remain errors.

For `before_auto_reply`, `NEXUS_HOOK_GATEWAY_MODE=required` fails closed when Gateway is
unavailable, disconnected, or lacks `before_auto_reply` capability. In `optional` mode, missing
Gateway/capability allows auto-reply, but once a provider advertises `before_auto_reply`, any
attempted evaluation that times out, disconnects, or hits backpressure still fails closed.

## Side effects and idempotency

Gateway deduplicates hook evaluation by stable invocation identity, but arbitrary external side
effects are at-least-once. A crash after the program performs an effect but before Gateway records
completion can cause a retry. Use `invocationId` as the idempotency key in the external system.

`after_receipt` means after canonical message acceptance, not after every recipient delivery. One
thread post therefore has one receipt-hook identity regardless of fanout size.

## Trust and resource limits

Local hooks are trusted programs running as the Gateway operating-system account. Nexus does not
sandbox them. Install only code you trust and protect `$NEXUS_HOME/gateway/hooks.d` accordingly.

Gateway still bounds accidental failure: argv execution uses `shell: false`, only declared
environment values are forwarded, concurrent child processes are bounded, stdout is capped at
4 MiB, retained stderr at 64 KiB, and timed-out process trees are terminated. Daemon credentials,
harness OAuth state, provider API keys, and the Gateway signing private key are not forwarded
automatically.

## Audit and provenance

Gateway stores hook runs and invocations in its own persistent database. Each execution records the
declared entrypoint, runtime, entry artifact SHA-256, stable invocation ID, outcome, and an Ed25519
signature. Compact ordered provenance is merged under
`message.metadata._nexus.hooks.executedBy`; the original body is not duplicated there.

```bash
curl -s http://localhost:4100/api/v1/hooks
curl -s http://localhost:4100/api/v1/hooks/public-key
curl -s 'http://localhost:4100/api/v1/hooks/audit?limit=20'
```

The audit response marks executions `verified` after checking them against the active Gateway
public key. Administrative callers see local paths and stored results; other authenticated callers
receive a redacted view. The signature attests to the declared entry artifact and execution tuple,
not to transitive files or programs loaded by that artifact.

## Hooks for plugins

A plugin lists its hooks in `nexus-plugin.json`, in a field of their own next to `provides`:

```json
"requires": { "minNexusVersion": "0.3.2" },
"hooks": [
  { "hook": "message.accepted", "rpc": "messages", "transport": "worker", "timeoutMs": 5000 }
]
```

Nexus calls the plugin's program with `rpc` as the method, in the same way as for `provides`.
`timeoutMs` counts up to 10 seconds. These hooks only tell what has already happened: nothing waits
for the answer, and the answer changes nothing. An answer means that the plugin has what it was told,
unless it is an error or says `"isError": true` or `"allow": false`. After that or no answer in time the same is told again, up to six times within
about a minute and a half, and then once there is something new or the plugin or Nexus starts again.

A plugin does one thing at a time in its worker, so a long answer to a hook also holds up its tools.

### `message.accepted`

Told once Nexus has accepted a message, in order, up to 32 messages in one call:

```json
{
  "messages": [{
    "messageId": "m_...",
    "scope": "dm",
    "from": { "id": "a_...", "kind": "agent" },
    "to": { "ids": ["h_..."], "threadId": null, "topic": null },
    "answers": ["m_..."],
    "summary": null,
    "body": "yes",
    "autoReply": false,
    "createdAt": 1798106901723
  }]
}
```

- `from` and `to` are the IDs Nexus found itself, never what a sender claims. IDs that start with
  `h_` are people, `a_` are agents. A person who has never used this Nexus has no ID yet; `to.ids` is
  then empty.
- `answers` holds the messages this one replies to, at most the newest 1024. It is empty when nothing
  says so.
- A message is written down for each listener together with its acceptance and stays there until the
  plugin has it, also over a restart. If Nexus or the plugin stops after the plugin has acted and
  before that is noted, the message comes again with the same `messageId`. Do the work once by that ID.
- Told are messages of agents on this computer and of the person at it. Messages from other computers
  and other people, and notifications, are not.
- A plugin is not told of messages that its own running program, or a program started by it, sends
  with the `nexus` command, with or without the Gateway. Nexus finds out itself whose program it is.
  A program that calls the Gateway over HTTP on its own is not recognised. If Nexus does not answer
  or does not know the program, for example because it no longer runs under the plugin, `nexus`
  does not send with the Gateway running and says why.
- Switching a plugin off forgets what was kept for it. Once the switch is reported as done, new
  messages follow it. If something old cannot be cleared, switching on fails with the reason and the
  plugin stays off.

### `data.saved`

Told when another plugin has saved something. Never what was saved: read it yourself, from the
position you have.

```json
{ "changed": [
  { "plugin": "shop", "names": ["shop_open_orders"] },
  { "plugin": "journal", "names": [], "savedPosition": 42 }
] }
```

- `names` are published tables and views (`storage.exports`) of the plugin that this plugin reads
  (`storage.consumes`). A view counts as changed when a table behind it has changed. Changes to
  tables that are not published are told to nobody.
- `savedPosition` is for plugins that keep their data in a file of their own. Such a plugin puts
  `"savedPosition": 42` into the `result` of an answer, a whole number that rises with every commit,
  also when a repeated request has changed nothing. Plugins that name it in `dependencies` are told.
- `"savedPosition": null` means that the plugin ended before it had answered. It may have saved
  something, so read on from your position. This is told once until the plugin answers again.
- At most one call is under way for each listener. What changes meanwhile comes together in the next,
  with the last position.
- At a start of Nexus or of a listener it is told of the published data it may read and of the
  positions Nexus knows. Read again then: these notices are not kept.
- Rows that Nexus removes itself when their retention ends are not reported.

### Listening from another program

A program of the person at this computer, or of a plugin, can listen without the Gateway, on the
socket of Nexus (on Windows a named pipe) that `daemon-ipc-endpoint.json` in the Nexus home names. It
sends one request in the usual form, a length in four bytes, highest first, and then JSON:

```json
{ "version": 1, "token": "...", "requestId": "1", "caller": { "...": "..." },
  "call": { "mode": "query", "method": "events.subscribe", "params": { "events": ["data.saved"] } } }
```

`version` and `token` are in the same file. After the answer every event is one more frame:
`{ "event": "data.saved", "data": { "changed": [...] } }`. The person hears of all plugins, a plugin's
program of the same as the plugin's hook. Agents are refused. The first notice comes at once, further
ones at most every 50 ms with all that is new by then. Subscribe first, then read, and do both
again after a lost connection.

### What the log shows

Every call Nexus makes in a plugin and every request a plugin makes to Nexus leaves one line in the
log of Nexus: the plugin, the hook or function, the IDs of the messages, how long it took, and how it
ended (`done`, `refused`, `too slow`, `failed` or `stopped`), with the number of the attempt when the
same is told again. The text of a message, keys and the words of an error are not in it. Neither is
anything a plugin writes into a request, unless it has the form of an ID; a refused request for
something that plugins do not use is called `other`.

```sh
nexus logs --search m_...        # one message through all plugins that heard of it
```

What a plugin writes to its standard error output goes into the event log as it is, line by line, and
stays there for as long as other `info` lines, three days by default. It is not in `daemon.log`. Of a
line longer than 16 KiB the rest is left out.

```sh
nexus logs --event plugin.worker.stderr --search my-plugin
```

### Hooks this Nexus does not know

A plugin that names an unknown hook is not started, and `nexus plugins list` says which hook is
missing. Other plugins are not affected. Versions before 0.3.2 pass over the `hooks` field and would
run the plugin without its hooks, so set `requires.minNexusVersion`. Going back to such a version
keeps the list of plugins readable. If that version then changes the list, the field is dropped from
it; run `nexus plugins upgrade` for the plugin after returning to a newer Nexus.

## Supported surface for hook files

Local executables, the three message-boundary events (`before_send`, `after_receipt`, and
`before_auto_reply`), and the three named delivery timing policies are the complete public surface
for hook files. Additional events, HTTP callback runners, hook language SDKs, and programmable custom
timing policies are not supported.

## See also

- [Architecture](architecture.md)
- [Extending Nexus](extending-nexus.md)
- [REST API](rest-api.md)
- [CLI reference](cli.md)
