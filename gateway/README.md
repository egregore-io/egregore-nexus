# @egregore/nexus-gateway

The canonical Nexus REST, WebSocket, AG-UI, and MCP backend.

```bash
npm install --global @egregore/nexus-gateway
nexus gateway install
nexus webconsole launch
nexus update --check
```

This package installs the `nexus` CLI and bundles the `nexus-webui` command. Install the complete
stack with `@egregore/nexus`.

`nexus gateway install` ensures the daemon service first and registers the Gateway with the native
per-user supervisor. `nexus webconsole launch` starts dependencies, waits for health, and opens the
browser. `nexus update` updates the CLI, Gateway, and bundled Webconsole together.

## Gateway health under projection load

`GET /api/v1/health/live` checks whether the HTTP server is answering. It
returns only `{"status":"ok"}` and requires no database or daemon access.
`GET /api/v1/health` also checks canonical-store readiness. Concurrent
readiness probes share one store read and return HTTP 503 if that read takes
longer than 250 ms.

The canonical SQLite client runs on a dedicated worker thread. The projection
consumer groups up to 32 contiguous, fresh identity and runtime events in one
transaction. Within each batch it writes the last identity for each agent,
retains every source event, and acknowledges each in sequence after commit.
Replays, epoch changes, invalid frames and message delivery keep their individual
settlement rules. The pending queue holds at most 256 frames by default and
requests daemon replay if it overflows.

## Stopping the Gateway

SIGTERM and SIGINT stop new headless HTTP connections and recording intake. The
drain starts even if the Gateway is still probing readiness. The Gateway allows
up to 60 seconds for admitted records to finish, closes the writer's input, and
waits up to five seconds for its finalizer to exit. A stuck finalizer is
terminated and a nonzero writer exit fails the stop. The Gateway removes its
discovery record during teardown. A failed or incomplete flush returns
exit status 1. Writes with an uncertain commit are never retried. The launcher
has a 75-second shutdown deadline for stalled dependencies. On systemd,
`KillMode=mixed` sends the initial signal to the Gateway so the recorder can
finish. The generated Gateway unit sets a 90-second service timeout.
