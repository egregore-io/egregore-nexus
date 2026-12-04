# C-TOOL v1 — the canonical tool-call contract

Every `agent.update` event with `kind: "tool_call"` carries a payload conforming to
`ToolCallData` (`core/crates/nexus-contracts/src/events.rs`, typeshared to
`gateway/src/shared/types/contracts.gen.ts`). This is the ONE shape for tool activity —
live stream, stream store, materialized history, replay, and the AG-UI projection all
speak it. Consumers (recorders, webui, TUI) never reverse-engineer per-harness
payloads.

## The shape

```jsonc
{
  "id": "tc_1",            // REQUIRED — merge key across the call's phases
  "tool": "shell",         // REQUIRED on the opening event — canonical machine name
  "title": "/usr/bin/zsh -lc 'ls'", // display-only; may be a command line; NEVER identity
  "kind": "execute",       // source taxonomy (ACP kind / codex item type), when known
  "status": "in_progress", // in_progress | completed | failed | ...
  "input": { "command": "ls" },     // STRUCTURED args — object/array, never a JSON string
  "output": "listing",     // structured or text output, when the harness exposes it
  "content": "listing",    // harness display content (ACP content blocks), optional
  "locations": []          // ACP follow-along locations, optional
}
```

Updates after the opening event are PARTIAL patches: same key names, only the fields the
update carries, merged by `id`. `tool` appears on a patch only when derivable.

## Producer law

Every harness adapter MUST construct its tool_call payloads through `ToolCallData` (or
emit exactly its key names for patches):

| Lane | Where | `tool` derivation |
|------|-------|-------------------|
| ACP harnesses | `core/crates/nexus-acp-stream/src/lib.rs` | ACP `kind`; `execute` → `shell` |
| antigravity native | `core/crates/harness/antigravity/src/native/codec.rs` | `PreToolUse` / `PostToolUse` `toolCall.name` |
| codex app-server | `core/crates/harness/codex/src/app_server/translate.rs` | `commandExecution`→`shell`, `fileChange`→`edit`, `webSearch`→`search`, mcp → `{server}/{tool}` |
| claude native + transcripts | `core/crates/harness/claude/src/native/codec.rs` + `core/crates/nexus-transcript/src/claude.rs` | JSONL/hook `name` (already machine: `Read`/`Write`/`Bash`) |
| opencode | `core/crates/nexus-agent/src/adapter/opencode/native.rs` + `opencode_plugin_bridge.rs` | registered tool name (`bash`, `write`, …) |
| hermes | `core/crates/nexus-agent/src/adapter/hermes/native.rs` | OpenAI-style function name |

Rules:

1. `tool` is a machine name. Never a human title, never a command line.
2. `input` is the structured args value. Never pre-stringified JSON, never null-padded.
3. **Deliberately lossy bounded sanitization & portable JSON** (`nexus_transcript::tool_sanitize`):
   BEFORE emission, every lane runs tool payloads through the shared sanitizer:
   - Strings exceeding 8 KiB UTF-8 or inline base64 data URIs (`data:<mime>;base64,…`) are
     deliberately omitted as `"[omitted]"`.
   - Integers/floats outside the IEEE-754 portable-JSON safe range (`|n| > 9_007_199_254_740_991`)
     or non-finite floats are lossily converted to decimal strings; `-0.0` is normalized to `0`.
   - Nested containers deeper than 24 levels are collapsed to `"[truncated: max depth exceeded]"`.
   - Wide arrays/objects (> 256 items/keys) and payloads exceeding the aggregate 128 KiB
     Python `ensure_ascii=True` JSON byte budget (256 KiB across a pre-assembled `tool_call`
     object) or 4,096-node budget are truncated with explicit truncation markers so downstream
     double-escaped chunked hook batches stay far below the 8 MiB wire ceiling.
   - Emitted tool payloads are bounded observations, never guaranteed faithful full-payload copies.

## Consumer law

- The materializer persists `tool` + the raw `input` object on the merged block
  (`agent_session_materializer.rs::merge_tool_call`); `argsJson` is display-only.
- Replay (`gateway/src/server/agui/agentSessionProjection.ts`) hands back `tool` and the
  structured `input` exactly as stored. It NEVER re-stringifies a JSON string — the
  double-encoding would turn the argument object into an opaque string.
- The AG-UI mapping (`mapAgentUpdate.ts`) sets `toolCallName` from `tool` (title only as
  fallback) and emits `TOOL_CALL_ARGS.delta = JSON.stringify(input)` — stringified
  exactly once, so `JSON.parse(delta)` returns the original object. These complete
  values carry `append: false`: consumers replace the prior argument snapshot,
  including a non-prefix change or empty replacement. An absent `append` or
  `append: true` retains legacy delta semantics. Consumers must be paired before
  activating this additive marker; a legacy concatenating reader is incompatible.
  Result content/status remains independent of argument updates.
- A `TOOL_CALL_RESULT` can carry partial output with `status: "in_progress"` and
  `append: true`; its event type alone is not terminal success evidence. Preserve
  the accumulated bytes and running status. If observation ends without a native
  terminal result, report the result as unavailable, not successful. An explicit
  completed result with empty output remains successful; an explicit failed result
  remains failed. Legacy result events without a status keep their existing meaning.

## The fidelity gate

`gateway/src/server/agui/streamFidelity.test.ts` pins the invariant: for the same
logical call, the live lane and the replay lane produce the same canonical
`toolCallName` and arg payloads that parse back to the same object. **Adding a harness
means adding a fixture there** (see `adding-a-harness.md`), and its adapter's own unit
tests must assert `tool` + `input` on its emissions.
