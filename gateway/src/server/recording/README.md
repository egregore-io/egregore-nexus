# Gateway-owned PACT recording

The Gateway and daemon read the absolute, owner-private recording directory from
`[recording]` key `root` in `$NEXUS_HOME/nexus.toml`. It must already exist and
have no symlink components. Only the default `$NEXUS_HOME/recordings` may be
created automatically when no root is set. The recorder receives the resolved
path. The old Gateway variable is retained on upgrade for rollback only.

Both API-only and packaged Gateway listeners support these environment settings:

| Setting | Contract |
| --- | --- |
| `NEXUS_RECORDING_BINARY` | Absolute path to the packaged Rust recorder. Hook recording and history reads use the same validated binary. |
| `NEXUS_RECORDING_PYTHON` | Absolute, qualified interpreter with the recorder, SDK and compatible native wheel installed. Trusted virtualenv interpreter symlinks are supported; invocation preserves the virtualenv and uses `-I`. |
| `NEXUS_RECORDING_TOKEN_FILE` | Optional private regular file containing an ordinary Gateway access token. Required outside trusted local-operator mode. |
| `NEXUS_RECORDING_GATEWAY_URL` | Optional canonical HTTP(S) source URL, including a reverse-proxy base path if needed, without credentials, query, fragment or trailing slash. Defaults to the local listener URL. |

HTTPS/reverse-proxy deployments must configure their canonical externally reachable
Gateway URL. Recorder children and history clients must use that exact URL. A
`localhost` alias, a different port, or another proxy URL does not silently adopt
the same recording namespace. Request `Host` headers never choose that namespace.

The Gateway never installs Python packages, adopts Lens archives, changes directory
permissions, starts a harness, or sends agent input. The Python child consumes the
public SDK using an exact `(Gateway URL, agentId, sessionId)` binding. Gateway Node
code and the SDK do not load the native PACT library.

## Ownership and credentials

One exclusive SQLite transaction in private `.gateway-owner.sqlite3` fences the
root. A bundled helper uses only the configured interpreter's Python standard
library, not PACT. The lock file persists; its kernel ownership does not. Gateway
process death closes the helper's stdin and releases the transaction. Startup may
wait up to one second for an existing kernel owner to release, without stealing
ownership. Shutdown cancels a pending acquisition. There is no PID-based or timed
stale-lock takeover.

A versioned manifest binds the root to its exact Gateway URL. Existing unrelated
contents, foreign manifests, unsafe lock files and unsafe SQLite sidecars are
refused. A legacy marker-only `.gateway-owner.lock` is still refused: stale legacy
markers require explicit operator migration, never automatic removal or PID
guessing. A clean shutdown of the old Gateway removes its legacy marker.

Clean shutdown joins every managed child before releasing the root transaction.
Unexpected helper death or lock-path replacement stops new admission and closes
managed children; it does not continue under a lost fence. After a crash, a
successor still respects each surviving native recorder's own OS-backed lock and
retries that known availability condition. This lifecycle is tested with real
disposable processes on Linux; it is not a full Windows qualification.

Only local-operator mode automatically issues credentials. Each writer receives
an ordinary token restricted to exactly `agent:read` and `message:read`, through
private stdin. Its Gateway-owned credential is revoked only after the child has
actually closed. Rotation stops the old child before minting and starting its
replacement; no two writers for the same binding overlap.

An external token file must carry exactly those two scopes, no wildcard or extra
scope, and have more than five minutes left before expiration when admitted. The
original token actor must pass the canonical session owner/delegate ACL. There is
no privileged fallback. External tokens are never refreshed, replaced or revoked
by the recorder. Operators may replace the private file with a fresh scoped token;
availability admission retries continue with capped backoff. Invalid scope or ACL
denial remains terminal and visible. Expiring credentials trigger an orderly stop
at the five-minute margin.

## Bounded observation

After listener readiness, the supervisor polls Gateway-owned canonical runtime
descriptors. It admits at most 32 active exact bindings. Overflow lanes report
`capacity` / `recording_capacity_reached`; this is not a complete-fleet guarantee.
Only retained stream evidence available when a lane is admitted can be recorded.
Detected gaps remain visible and are not converted into fabricated continuity.

For hook recording, a full buffer rejects new events before commit. The session's
retryable pressure warning clears when its latest admitted write commits, even
without a new event. Rejected events are logged and never replayed; recovery does
not mean the rejected events were recorded.

Only identified availability faults retry automatically: source unavailable/not
ready, native recording locked, child closed/unavailable/timed out/busy, and
credential unavailable. Backoff starts at 500 ms and caps at 30 seconds; there is
no cumulative attempt limit. A healthy `recording` status resets consecutive
availability attempts; merely `starting` does not. Protocol, identity, integrity,
unknown worker errors and durable gaps remain terminal and visible. A true gap is
never fabricated into continuity. Status reads report cached worker
state; saved history remains readable when its writer is failed or offline.
At most four independent read-only history children may run at once. They never
receive a token or a `start` request and cannot initialize a missing recording.

## Read APIs

Both routes require normal Gateway authentication, `message:read`, the exact
canonical target and the same owner/delegate ACL as exact session events:

```text
GET /api/v1/agent-sessions/{sessionId}/recording?agentId={agentId}&expectedSessionId={sessionId}
GET /api/v1/agent-sessions/{sessionId}/history?agentId={agentId}&expectedSessionId={sessionId}&direction=before&limit=80
```

History accepts `direction=before|after`, `limit=1..200`, and an opaque `cursor`.
It returns worker-native records, before/after cursors, availability flags and a
native file/branch/revision identity. Cursors are not transferable between exact
bindings or recordings. Neither read route warms, launches or resumes a harness.
Disabled or failed service startup returns a safe 503 error; history child
capacity returns 429. Detailed child stderr and credential values are not exposed.
