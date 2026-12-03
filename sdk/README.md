# Nexus SDK

The Python package currently provides read-only observation of an exact existing
agent session through the Gateway's canonical retained SSE endpoint. It does not
start services, wake agents, send input, or manage recordings.

See [the Python reader](python/README.md) for the API, local package installation,
bounded replay, confirmation, gaps and cleanup. The [shared fixture](fixtures/session-events.v1.json)
contains synthetic examples of every current parent update kind. Canonical agent
updates are source facts, distinct from AG-UI presentation and terminal bytes.

The Gateway advertises the selected profile under
`GET /api/v1/capabilities` → `protocol.surfaces.canonicalSessionEvents` and documents
its request, binding headers, source descriptor and frames under
`GET /api/v1/openapi`. Authentication and exact-session authorization are checked
when opening each connection, including reconnects. This is not a promise of
immediate credential revocation for an already open connection.

## Cross-runtime verification

After installing the local Python wheel in a disposable Python 3.11+ environment
and installing Gateway development dependencies:

```sh
SDK_TEST_PYTHON=/absolute/path/to/venv/bin/python \
  pnpm --dir gateway exec vitest run src/routes/api/v1/sessionEventReader.test.ts
```

This test starts an ephemeral loopback Gateway listener with in-memory identities
and synthetic source events, then reads it through the installed Python package.
It checks binding, canonical payloads, local confirmed progress, no command
submission, and source closure. It uses no host daemon, provider or recording.
Without `SDK_TEST_PYTHON`, the cross-runtime test is explicitly skipped; ordinary
Gateway tests do not require Python.

There is no TypeScript client or native recording worker in this package. Child
lanes, history APIs and recorder integration are not supported by this reader.
No SDK publication or all-platform headed-session qualification is implied.
