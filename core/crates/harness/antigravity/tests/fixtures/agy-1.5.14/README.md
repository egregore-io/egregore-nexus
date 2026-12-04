# Captured Antigravity (`agy`) 1.5.14 Fixtures

Raw protocol artifacts captured from the real `agy` binary (`agy --version` -> `1.5.14`)
on Linux on 2026-11-23. Every `Supported` capability declared by `nexus-harness-antigravity`
must be backed by a checked-in capture in this directory.

## Headless ACP (`agy acp`)

Captured over stdio JSON-RPC against `agy acp` in a clean throwaway workspace with a real
turn (`initialize` -> `session/new` -> `session/prompt` -> `session/resume`):

- `acp_initialize.json`: exact `initialize` result payload (`protocolVersion: 1`,
  `agentInfo.version: "1.5.14"`, `agentCapabilities.sessionCapabilities.resume: {}`).
- `acp_session_new.json`: exact `session/new` result payload (`sessionId`, `configOptions`
  with `category: "model"` / `currentValue: "gemini-4-neon"`, and `models.currentModelId:
  "gemini-4-neon-high"` which concatenates model + thinking level, demonstrating why
  `AcpModelMetadataDialect::ConfigOptions` is used).
- `acp_session_prompt.json`: exact `session/prompt` result payload (`stopReason: "end_turn"`,
  per-turn `usage` with `inputTokens: 8905`, `outputTokens: 25`, `thoughtTokens: 21`,
  `totalTokens: 8930`).
- `acp_usage_updates.json`: exact `session/update` JSON-RPC notifications with
  `sessionUpdate: "usage_update"` (`used: 0 -> 8930`, `size: 1048576`).
- `acp_session_resume.json`: exact `session/resume` result payload reopening the same
  `sessionId` silently without replaying prior turns.

## Headed Native Hooks & Transcript (`agy` plugin bridge)

Captured from `agy` `1.5.14` on Linux on 2026-11-23 using a launch-local `.agents/plugins/nexus-bridge/`
plugin whose `PreToolUse` handler logs the JSONL envelope and exits `0` with **empty stdout**
(emitting no permission decision), and `--settings` trusting only the daemon-owned private session
directory (`cwd`) while passing an external workspace via `--add-dir`:

- `headed_hooks_approved.jsonl`: full lifecycle hook sequence (`SessionStart`, `PreInvocation`
  `invocationNum: 0`, `PreToolUse` `read_file`, `PostToolUse` `read_file`, `PostInvocation`
  `invocationNum: 0`, `PreInvocation` `invocationNum: 1`, `PostInvocation` `invocationNum: 1`,
  `Stop` with `fullyIdle: true`, `terminationReason: "NO_TOOL_CALL"`, `continuationActive: false`,
  `executionNum: 0`) where `PreToolUse` empty stdout preserves normal tool approval and
  `--add-dir` works without pre-trusting the user workspace in `trustedWorkspaces`.
- `headed_transcript_approved.jsonl`: matching `transcript_full.jsonl` (`USER_INPUT` wrapped in
  `<USER_REQUEST>`, `PLANNER_RESPONSE` rows with `step_index`, `model`, `created_at`, `thinking`,
  `content`, `input_tokens`, `cache_read_tokens`, `output_tokens`, and `GENERIC` tool result row)
  backing `model_reporting::profile()` (`ResponseReported` = `Supported`, `LastResponse` usage =
  `Supported`).
- `headed_hooks_denied.jsonl`: real hook capture with the same empty-stdout `nexus-bridge`
  `PreToolUse` observer running alongside an operator `PreToolUse` deny hook
  (`{"decision":"deny","reason":"operator-policy-denied"}`). Proves empty stdout preserves
  operator policy denial (`write_file` did not execute, no `PostToolUse` fired, turn completed
  with `Stop`). Contrast: returning `{"decision":"allow"}` in `PreToolUse` bypassed `--mode plan`
  and returning `{}` denied every tool call.
- `headed_transcript_denied.jsonl`: matching `transcript_full.jsonl` showing step 2 `GENERIC`
  `status: "ERROR"` with `"error": "tool call denied by pre-tool hook: operator-policy-denied"`.
