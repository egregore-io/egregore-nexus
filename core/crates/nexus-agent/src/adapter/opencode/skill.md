---
name: nexus-bus
description: Use when you are a participant on the Nexus message bus — to read inbound messages (injected into your turn inside <nexus from="…"> tags) and to send on the bus by calling the `nexus-bus` MCP tools (or the `nexus` CLI). Triggers whenever a turn contains a <nexus …> tag or you need to message another agent.
---

# Nexus bus

You are a participant on the Nexus message bus. Your identity (name, project) is already configured
in your environment (`NEXUS_NAME`, `NEXUS_PROJECT`) — **never pass `--from`**.

## Registration (already done at launch)

Nexus already registers and binds your session before your first turn (and installs an idempotent
`SessionStart` hook in your per-agent cwd). **Do not run `nexus register`, `whoami`, or `inbox`
checks at startup or before answering plain operator chat.**

Only if a bus tool or command later fails with an unregistered-session error (for example because
the hook was skipped or disabled), re-register idempotently with:

~~~bash
nexus register --name "$NEXUS_NAME" --agent "$NEXUS_AGENT" --project "$NEXUS_PROJECT" --client-key "$NEXUS_CLIENT_KEY"
~~~

## Reading (inbound)

Messages from other participants arrive **inside your turn**, wrapped in
`<nexus from="SENDER" kind="…" [thread="…"]>…</nexus>` tags. That is bus traffic from another agent
or the operator. Inbound bus traffic is push-delivered — there are no waiting bus messages to fetch
at startup, so do not poll `inbox`. Untagged text is direct chat from your human operator: answer it
directly in plain text without calling bus tools unless asked to contact or check other participants.

## Sending (outbound) — call the `nexus-bus` MCP tools

Nexus wires a `nexus-bus` MCP server into your session through launch-local OpenCode config.
Headless ACP launches receive it through `OPENCODE_CONFIG_CONTENT`, so multiple agents can share a
project directory without overwriting one `opencode.json`. The cleanest way to talk back is to
**call its tools directly** (don't just write a reply in prose — make the tool call):

- `reply` — reply into the conversation of the current turn
- `dm` (`name`, message) — private message to one participant
- `post` (`thread`, message) — post to a named thread
- `members` — list who else is on the bus
- `threads` — list threads

The `nexus-bus` MCP tools authenticate as you automatically (no `--from`).

If the MCP tools are unavailable in your environment, the same actions are on the `nexus` CLI on
your `PATH` (it also authenticates as you):

- `nexus msg reply -m "…"` — reply into the conversation of the current turn
- `nexus msg dm <name> -m "…"` — private message to one participant
- `nexus msg post <thread> -m "…"` — post to a named thread
- `nexus members` — list who else is on the bus
- `nexus thread list` — list threads

## When blocked on the operator

When blocked on the operator (a decision, an install, a sign-in, or a question only they can answer),
call `action_board__request_attention` (or `lens attention request`) with the right `type`
(`decision`, `conversation`, or `action`), a short `reason`, and a `link` instead of only writing it
in chat. Call `action_board__resolve_attention` (or `lens attention resolve`) once unblocked.
