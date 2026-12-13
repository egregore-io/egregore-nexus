# Server-Side Voice Transcript Cleanup Hook

SDK userland hook (`layer: "bus"`, `tier: "alter"`, `block: "local"`, `onFailure: "fail_open"`) that cleans raw voice-origin transcripts on the server via Gateway's `before_send` hook pipeline before persistence or agent delivery — covering both bus `send` (`dm` / `post` / `reply`) and the session composer prompt path (`POST /api/conversation/prompt` and AG-UI WebSocket `input`).

## Wire Contract (Lens -> Nexus Bus & Session Prompt)

Attach voice-origin metadata on bus `send` or session `prompt` (`POST /api/conversation/prompt` / AG-UI WS `input`):

```json
{
  "text": "um make it 42 sorry 24 on nexus",
  "metadata": {
    "origin": "voice",
    "voiceContext": {
      "before": "Working on Nexus: ",
      "selection": "",
      "after": "",
      "cue": "sorry"
    }
  }
}
```
(For bus `send`, the text field is `"body"`.)

- `metadata.origin === "voice"` (or `metadata.voiceOrigin === true`) triggers cleanup.
- All non-voice messages return `{ "action": "continue" }` immediately with zero model calls.
- `metadata.voiceContext` is optional (`before`, `selection`, `after`, `cue`).
- On success, `message.body` is replaced with the cleaned transcript and `metadata.voiceCleanup` carries `status: "cleaned"` plus a T-898 `HookVerdictReceipt` (alongside Gateway's signed Ed25519 `HookExecutedBy` receipt).
- On failure, timeout, empty/oversized output, or prompt-tag leak, `message.body` is left unchanged (raw fallback) and `metadata.voiceCleanup` records `status: "fallback"`, `reason`, and a receipt.

## Cleanup Model

Uses `codex exec --model gpt-5.4-mini` via the operator's existing ChatGPT/Codex subscription (`--ephemeral`, `--sandbox read-only`, `--ignore-user-config`, `--ignore-rules`, all tools/plugins/hooks disabled, scrubbed environment, isolated temporary working directory, 7s timeout). Override with `VOICE_CLEANUP_MODEL` or `VOICE_CLEANUP_TIMEOUT_MS`.

## Install in `~/.nexus/gateway/hooks.d/`

Copy `voice-cleanup.toml`, `entry.mjs`, and `voice-cleanup.mjs` (preserving the relative import to `@egregore/nexus-sdk` or `sdk/javascript/src/hooks.mjs`) into `~/.nexus/gateway/hooks.d/`.
