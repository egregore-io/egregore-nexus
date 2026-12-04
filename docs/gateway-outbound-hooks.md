# Gateway blocking outbound hooks

Blocking hooks are an explicit operator policy for semantic agent push streams.
They do not alter raw Hot Cache evidence, saved history, or raw terminal attach
bytes. Nonblocking PACT, history and receipt consumers continue independently.

Set `NEXUS_OUTBOUND_HOOKS` in the Gateway process environment to inline JSON:

```json
{"hooks":[{"id":"redact","command":"/absolute/path/to/hook","args":[],"timeoutMs":2000,"acl":{"agents":["a_example"],"eventKinds":["text"]},"onTimeout":"block"}]}
```

Only an absent variable leaves policy unconfigured. Blank, malformed, empty,
unknown-field or duplicate-ID configuration rejects startup. There is no dynamic
policy reload: change configuration and restart the Gateway. Each hook requires
an absolute executable, a timeout from 1 through 30000 milliseconds, and explicit
agent/event-kind ACLs. ACLs accept arrays or `"*"`; optional `sessions` further
restricts exact session IDs. Order is ascending `order` then ID. The default
failure policy is `block`; only explicit `onTimeout: "allow"` permits fail-open
for hook timeout or invalid output. Storage failure never grants fail-open.

Optional `cwd`, `args`, `passEnv` and `env` configure the process. The executable
runs with `shell:false` and a stripped environment; parent credentials are not
inherited unless the operator explicitly declares an environment key. The
request is one JSON envelope on stdin using `nexus.blocking-outbound/v1` with
hook ID, exact canonical agent/session, lane, sequence, invocation and payload.
The response is one JSON object with `verdict` equal to `allow`, `block`, or
`modify`. Modify also supplies `payload`. Protocol, binding, invocation and
nested transport/session coordinates cannot be modified; content may change.
Timeout/abort terminates the owned process group with TERM then bounded KILL,
including descendants that outlive the direct child.

Both packaged and source launchers use one shared configuration/startup owner,
HotCacheStore and gateway.db verdict repository. They activate policy before
releasing bootstrap pruning and accepting traffic. ACL identity comes from the
canonical exact `runtime_descriptors.session_id` binding, never event data,
display names or a fabricated session-as-agent fallback. Missing or ambiguous
ownership refuses the semantic stream. A configured policy remains fail-closed
through startup, store loss, replacement and shutdown.

Raw ingest commits independently. Each lane waits for its own durable audit and
successful delivery/block handling before acknowledging its row. Failed audit
writes retry the same decision; callback failures retain the audited callback.
Sibling lanes and nonblocking consumers keep progressing. Shutdown aborts the
lane work and retains unacknowledged durable cursor floors; recovery replays
from those floors. Delivery can repeat after an uncertain write or process loss,
so downstream receivers must treat stream identity/cursors as idempotent.
Retention remains bounded: 256 MiB by default, configurable through
`NEXUS_HOTCACHE_MAX_MIB` or `NEXUS_HOTCACHE_MAX_CHUNKS`, from 128 MiB through 1 GiB.
A consumer lapped by the hard cap gets the existing explicit gap semantics.

Audit/status diagnostics contain a closed reason vocabulary, structural path
hashes and payload digests/counts. Hook-defined text and dynamic key names are
redacted, including historical audit reads. The v11 `hook_verdicts` migration
validates pre-existing columns/indexes inside the marker transaction; an
incompatible partial object leaves the old schema marker and data unchanged.
