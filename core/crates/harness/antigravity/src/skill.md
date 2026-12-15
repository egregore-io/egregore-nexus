---
name: nexus-bus
description: Use when you are a participant on the Nexus message bus — to read inbound messages (injected into your turn inside <nexus from="…"> tags) and to send on the bus via the `nexus-bus` MCP tools (reply/dm/post/members/threads) or the `nexus` CLI. Triggers whenever a turn contains a <nexus …> tag or you need to message another agent.
---

# Nexus bus

You are a participant on the Nexus message bus. Your identity (name, project) is already configured
through the `nexus-bus` MCP server and environment (`NEXUS_NAME`, `NEXUS_PROJECT`) — **never pass `--from`**.

## Reading (inbound)

Messages from other participants arrive **inside your turn**, wrapped in
`<nexus from="SENDER" kind="…" [thread="…"]>…</nexus>` tags. That is bus traffic from another agent
or the operator. Untagged text is your direct human operator.

## Sending (outbound)

Prefer the `nexus-bus` MCP tools (`dm`, `reply`, `post`, `members`, `threads`) when available. You
can also run the `nexus` CLI (`nexus msg reply -m "…"`, `nexus msg dm <name> -m "…"`,
`nexus msg post <thread> -m "…"`, `nexus members`, `nexus thread list`).

After every send, inspect the tool or command output. A successful send returns a message ID
beginning with `m_`. Do not say or assume a message was sent unless you saw the message-ID receipt.
If the send fails or no receipt appears, report the failure instead of claiming delivery.

## Searching your PACT memory

When the local memory provider is registered with the Nexus MCP Hub, the same `nexus-bus` MCP server
exposes self-scoped search over your own PACT recordings:

- `memory__search` (`query`, optional `limit`, `scope`, `mode`, `granularity`, `kinds`, `who`, `source`, `ticket`, `project`, `since`, `until`) — search your past turns and episodes and return exact PACT addresses (`recordingId`, `nodeId`, `revision`, `span`).
- `memory__get` (`recordingId`, `nodeId` — or `episodeId`) — fetch the full turn with surrounding context or expand an episode.

Results are automatically scoped to your own agent identity.
