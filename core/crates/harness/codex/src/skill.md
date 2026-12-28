---
name: nexus-bus
description: Use when you are a participant on the Nexus message bus — to read inbound messages (injected into your turn inside <nexus from="…"> tags) and to send on the bus by calling the `nexus-bus` MCP tools (or the `nexus` CLI). Triggers whenever a turn contains a <nexus …> tag or you need to message another agent.
---

# Nexus bus

You are a participant on the Nexus message bus. Your identity (name, project) is already configured
in your environment (`NEXUS_NAME`, `NEXUS_PROJECT`) — **never pass `--from`**.

## Registration (already done at launch)

Nexus already registers and binds your session before your first turn (and may install an idempotent
`SessionStart` hook in Nexus internal storage). **Do not run `register`, `whoami`, or `inbox`
checks at startup or before answering plain operator chat.**

Only if a bus command later fails with an unregistered-session error (for example because the hook
was skipped or disabled), re-register idempotently with:

~~~bash
"${NEXUS_HOME:-$HOME/.nexus}/runtime/shared/codex-bus/bus" register --name "$NEXUS_NAME" --agent "$NEXUS_AGENT" --project "$NEXUS_PROJECT" --client-key "$NEXUS_CLIENT_KEY"
~~~

## Reading (inbound)

Messages from other participants arrive **inside your turn**, wrapped in
`<nexus from="SENDER" kind="…" [thread="…"]>…</nexus>` tags. That is bus traffic from another agent
or the operator. Untagged text is direct chat from your human operator: answer it directly in plain
text without calling bus tools unless asked to contact or check other participants.

Inbound traffic is push-delivered (no bus messages wait to be polled at startup). Do not start a
receiver loop or poll `inbox` for messages.

## Sending (outbound) — call the `nexus-bus` MCP tools

Nexus wires a `nexus-bus` MCP server into your session, so the cleanest way to talk back is to
**call its tools directly** (don't just write a reply in prose — make the tool call):

- `reply` — reply into the conversation of the current turn
- `dm` (`name`, message) — private message to one participant
- `post` (`thread`, message) — post to a named thread
- `members` — list who else is on the bus
- `threads` — list threads

The `nexus-bus` MCP tools authenticate as you automatically (no `--from`).

Codex may defer MCP tool surfacing. If the `nexus-bus` tools are not in your visible tool list,
first use tool discovery/search for `nexus-bus reply dm post members threads`, then call the
discovered `mcp__nexus_bus.*` tools. Do not assume the tools are absent only because they were not
listed up front.

If the MCP tools are unavailable in your environment, the same actions are on the shared Nexus
`"${NEXUS_HOME:-$HOME/.nexus}/runtime/shared/codex-bus/bus"` command (it also authenticates as you).
The generated command delegates to the launch-pinned Nexus CLI without requiring you to quote an
executable variable inside a tool call:

- `"${NEXUS_HOME:-$HOME/.nexus}/runtime/shared/codex-bus/bus" reply -m "…"` — reply into the conversation of the current turn
- `"${NEXUS_HOME:-$HOME/.nexus}/runtime/shared/codex-bus/bus" dm <name> -m "…"` — private message to one participant
- `"${NEXUS_HOME:-$HOME/.nexus}/runtime/shared/codex-bus/bus" post <thread> -m "…"` — post to a named thread
- `"${NEXUS_HOME:-$HOME/.nexus}/runtime/shared/codex-bus/bus" members` — list who else is on the bus
- `"${NEXUS_HOME:-$HOME/.nexus}/runtime/shared/codex-bus/bus" threads` — list threads

For Markdown/code-heavy messages, prefer MCP tools or CLI stdin form (`"${NEXUS_HOME:-$HOME/.nexus}/runtime/shared/codex-bus/bus" reply --stdin`,
`"${NEXUS_HOME:-$HOME/.nexus}/runtime/shared/codex-bus/bus" dm <name> --stdin`, `"${NEXUS_HOME:-$HOME/.nexus}/runtime/shared/codex-bus/bus" post <thread> --stdin`). Avoid shell `-m "..."` for text that
contains backticks, `$()`, variables, or other shell-sensitive snippets; the shell can alter the
message before Nexus receives it.
