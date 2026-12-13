# Consumer bus

A send receipt means **the destination admitted the envelope**. It does not mean
a worker has acted on it. An agent adapter waits for native input acceptance; it
does not wait for the model to finish a turn.

## Send and settle

Use an authenticated client of the local Gateway. In this example the operator
creates a pull consumer; an agent registers its own name. Read the delivery ID
from the response before acknowledging it.

```sh
nexus bus register '{"name":"worker","ttlMs":1800000}'
nexus bus send '{"to":"worker","payload":"AP+A","contentType":"application/octet-stream","idempotencyKey":"job-42"}'
nexus bus receive '{"name":"worker","limit":8,"leaseMs":30000}'
nexus bus ack '{"name":"worker","ids":["DELIVERY_ID"]}'
```

All operations use `POST /api/v1/bus/<operation>` with a JSON object. The CLI
accepts `-` to read it from stdin. MCP exposes the same operations through the
`bus` tool with `operation` and `request`. The [Python](../sdk/python/README.md)
and [JavaScript](../sdk/javascript/README.md) clients handle base64 conversion.

- Use `name` locally or `name@node` over an authorized link. Only the destination
  resolves the consumer. A link failure is not admission. If the response is lost,
  retry with the same idempotency key and identical request. Never reuse a key for
  a different send. No client-side background forwarding is implied.
- `payload` is standard base64; `contentType` and `headers` are optional. Only
  the native adapter renders bytes for a harness. Non-text input becomes a
  base64 literal. Normal messages yield until the current turn ends; a
  `headers.priority` of `urgent` requests interruption at a safe boundary.
- `receive` returns `deliveries` in sequence order. Each normal row has a stable
  `messageId`, a delivery `id`, `sequence`, `attempt`, `leaseUntil` and `expiresAt`.
  Times are Unix milliseconds. Sequences are ordered, not necessarily consecutive.
  Lease duration defaults to 30 seconds, maximum five minutes. Read at most 100
  rows per page. A lease cannot extend the message deadline.
- After accepting the work, ACK by delivery IDs or use `cursor` in place of
  `ids` to settle a received prefix. A cursor cannot skip unreceived work.
  `nack` with IDs releases a lease. Expired leases permit redelivery, so
  consumers must tolerate a repeated side effect.
- The identity store owns one obligation per recipient. Temporary runtime rows
  and legacy topic subscriptions are projections. Restart restores pending
  adapter work but does not automatically replay a native write of unknown outcome.

## Channels and presence

```sh
nexus bus create '{"channel":"jobs","channelType":"normal"}'
nexus bus subscribe '{"name":"worker","channel":"jobs","group":"pool"}'
nexus bus send '{"channel":"jobs","payload":"YQ=="}'
nexus bus create '{"channel":"meters","channelType":"ephemeral"}'
nexus bus send '{"channel":"meters","key":"meter-1","payload":"MQ==","ttlMs":60000}'
nexus bus receive '{"channel":"meters","cursor":0}'
```

The type is fixed at creation. Normal channels fan out to every ungrouped
subscriber and one member per group. Receive by consumer name. An ephemeral
channel retains only the latest unexpired value per key. Read by channel,
then use the returned cursor for changes. There is no ACK or dead letter for
these values.

Read `sys.agent.status` or `sys.agent.status@node` the same way. Nexus publishes
local presence under the agent ID, refreshing on changes and heartbeats. Missing
turn state is not proof of idleness. The Gateway filters linked results by visibility
and preserves the source's expiry. It does not republish remote facts locally.

For WebSocket delivery send `{"t":"bus.subscribe","name":"worker","cursor":0}`
or `{"t":"bus.subscribe","channel":"sys.agent.status","cursor":0}`. Each
`bus.delivery` carries a `delivery` object. Settle normal messages via the same
ACK operation as polling. Send `bus.unsubscribe` with the same selector to stop.
The old `sys.fleet.status` spelling is a compatibility projection, not a second feed.

## Dead letters

An unacknowledged normal delivery expires after 30 minutes by default.
A message's `ttlMs` overrides the consumer's registered TTL, which overrides
the default. Inspect a consumer's own dead letters, or use an authorized
operator for another consumer:

```sh
nexus bus dlq '{"name":"worker","action":"list","limit":20}'
nexus bus dlq '{"name":"worker","action":"peek","ids":["DELIVERY_ID"]}'
nexus bus dlq '{"name":"worker","action":"requeue","ids":["DELIVERY_ID"]}'
```

List returns metadata and a pagination cursor. Peek returns the retained
envelope. Requeue preserves envelope identity and relative order but issues
a new delivery ID, position and expiry. Discard removes entries immediately.
Retention expires dead letters after 24 hours. Use `action:"expire"` for an
explicitly audited early expiry. Mutations require IDs or explicit `"all":true`,
never both. An old ACK cannot remove a requeued delivery.

Registered local publishers can read `sys.delivery.expired` for their own
timeout notices. Each carries the original message ID, destination and reason,
not the application payload or headers. These values expire after 24 hours.
