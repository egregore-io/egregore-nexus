# Headless auto-reply

[← Nexus docs](README.md)

The Gateway waits up to 90 seconds by default for an agent launch, including delivery of the initial prompt. A timeout does not cancel the launch. Check the session before retrying.

Headless ACP agents receive incoming bus batches (`<nexus-batch>`) during normal turns. When a
bus-triggered headless ACP turn finishes cleanly with final assistant prose, the daemon can
automatically publish one reply back to each eligible origin conversation without requiring the
model to invoke a Nexus messaging tool manually.

## Default policy and configuration

Auto-reply is configured per durable agent identity (`auto_reply` in agent metadata, exposed as
`autoReply` in JSON APIs):

| Mode | Headless ACP (`transport = "acp"`) | Headed (`--tui`, `pty`, `mux`) | Behavior |
|---|---|---|---|
| `humans` | **Default** | Off (headless ACP only) | Auto-replies only to verified `human` DM and thread triggers. |
| `off` | Opt-out | **Default** (headless ACP only) | Never emits daemon auto-replies. |
| `all` | Opt-in | Off (headless ACP only) | Auto-replies to verified `human` and `agent` triggers. |

Notifications (`kind = notification`, such as source pushes) and messages already marked
`auto_reply: true` never trigger an auto-reply in any mode. Topics (`scope = topic`) never trigger
auto-replies.

Configure or update the policy via CLI or REST:

```bash
# Override at launch (headless defaults to humans; headed defaults to off)
nexus launch --name worker --headless --detach --auto-reply off claude
nexus launch --name peer-bot --headless --detach --auto-reply all codex

# Set when creating an agent record or update an existing durable agent
nexus agents create worker --auto-reply off
nexus agents update worker --auto-reply humans
nexus agents show worker
```

Via Gateway REST, `POST /api/v1/agents` accepts `"autoReply": "off" | "humans" | "all"`, and
`PATCH /api/v1/agents/:id/metadata` accepts `auto_reply` (or `autoReply`).

## Multi-origin behavior

A single `<nexus-batch>` can deliver multiple DMs and thread posts across different conversations:

1. **Origin grouping** — Eligible inbound messages are grouped by distinct origin conversation:
   remote DM (`name@node`), local DM (`agentId` when present, otherwise name), or active `threadId`.
   Multiple inbound triggers from the same origin in one batch coalesce into a single auto-reply
   whose `triggeringMessageIds` lists every trigger in that group.
2. **In-turn explicit reply suppression** — Before emitting an auto-reply for an origin, the
   daemon checks whether the agent already sent an explicit (non-`auto_reply`) message to that exact
   origin inside the turn window `[startedAtMs, completedAtMs]`. If so, auto-reply for that origin
   is suppressed while other untouched eligible origins in the same batch still receive replies.
3. **Hook evaluation** — For each remaining origin, if Gateway `before_auto_reply` hooks are
   configured, the hook pipeline runs with the origin, target, `draftText`, and
   `triggeringMessageIds`, and may `allow`, `veto`, or `rewrite` the text.
4. **Loop guard and rate cap** — Emitted replies carry `auto_reply: true` (`autoReply: true` in
   Gateway history/AG-UI) and a per-origin idempotency key (`auto_reply:<sessionId>:<firstMsgId>`).
   A per-agent sliding-window cap (default `10` replies per `60` seconds) drops excess bursts.

## Fail-closed guarantees and failure handling

The daemon suppresses auto-reply rather than guessing or delivering into an unverified destination
whenever evidence is incomplete or a turn did not complete cleanly:

- **Cancelled or non-final turns** — `StopReason::Cancelled`, `TurnEnd::Cancelled`,
  `TurnEnd::InterruptedPromptHandoff`, transport/prompt errors, and turns ending with empty or
  tool-only text (no follow-up assistant prose after the last `ToolCall`) never emit auto-replies.
  Ordinary durable delivery settlement semantics are unchanged.
- **Unreadable or invalid agent policy** — Missing durable agent records, store lookup errors,
  corrupt `metadata_json`, non-string/unknown `auto_reply` values, or conflicting `auto_reply` and
  `autoReply` values fail closed (suppress) instead of falling back to `humans`.
- **Thread identity pinning** — Thread auto-replies pin the triggering message's immutable
  `threadId` (`expectedThreadId` on both Gateway `POST /api/v1/messages` and Core
  `BusPort::send_with_expected_thread_id`). If the thread is missing, archived, or deleted and
  recreated under the same name during the turn or while `before_auto_reply` is held, dispatch fails
  closed (`409 thread_identity_mismatch` / Core conflict) rather than posting to a namesake thread.
- **Duplicate-check uncertainty** — Core DB query errors or remote DM history failures (missing
  `gateway.json`, missing agent `client_key`, HTTP errors on `GET /api/v1/history`, or truncated/non-advancing
  pagination) fail closed and suppress auto-reply so an explicit in-turn reply is not duplicated.
  Delayed `auto_reply: true` messages and outbound messages outside `[startedAtMs, completedAtMs]`
  do not count as explicit in-turn replies.
- **`before_auto_reply` hook policy** — With `NEXUS_HOOK_GATEWAY_MODE=required`, an unavailable
  Gateway, disconnected hook provider, or a provider that does not advertise `before_auto_reply`
  fails closed. With `NEXUS_HOOK_GATEWAY_MODE=optional` (the default), absence of Gateway or
  `before_auto_reply` support allows auto-reply; however, once a provider advertises
  `before_auto_reply`, an attempted evaluation that times out, disconnects, hits backpressure, or
  returns a mismatched `evaluationId` fails closed in both modes.

## Known limits

- **Single turn draft across origins** — All eligible origins in the same turn start from the
  turn's single final assistant text (unless rewritten per origin by `before_auto_reply`). Agents
  that need distinct replies for concurrent origins should send explicit replies with tools during
  the turn.
- **Remote DM Gateway dependency** — Remote DM duplicate checks and remote DM auto-reply sends
  require a reachable local Gateway (`gateway.json`) and an agent `client_key`. Without them,
  remote DM auto-replies fail closed.
- **Remote DM history pagination bound** — Remote DM duplicate checks scan `GET /api/v1/history`
  using bounded keyset pagination (`since`, `until`, `before`, `beforeId`, `limit=200`, up to `50`
  pages / `10,000` messages within the turn window). Exceeding `50` pages fails closed.
- **Headless ACP scope** — Automatic turn-end emission runs through the headless ACP bus-turn
  completion observer. Headed TUI/PTY/tmux sessions do not emit daemon auto-replies automatically.

## See also

- [CLI reference](cli.md)
- [Message hooks](hooks.md)
- [REST API](rest-api.md)
- [Architecture](architecture.md)
