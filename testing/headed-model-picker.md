# Headed model picker verification

The offline tests exercise authenticated Gateway requests, Core's exact-session routing, a simulated Claude terminal and an in-memory Codex app-server protocol peer. The vendor checks below require a disposable deployment built from this checkout.

## What the tests established

| Boundary | Evidence |
| --- | --- |
| HTTP and AG-UI | The exact-session catalog and the typed composer reach the configuration route. Read-only or unbound principals cannot queue changes. A switch acknowledgement has its own status and creates no prompt echo. |
| Core dispatch | Typed `/model opus` and a picker request reach the same bound control operation. The tested unauthorized caller reaches neither. Missing observations, retired observers, and explicitly mismatched runtimes or native roots cannot supply a running model. |
| Claude terminal | The fake terminal observes the command at the idle boundary. A newer request supersedes a queued one. An unverified modal holds back ordinary prompt input. Hook and transcript fixtures distinguish native confirmation, rejected choices and a dismissed dialog. The adapter advertises the possibility of changing the global default. |
| Codex protocol | The in-memory peer checks that every catalog page and switch validation uses the provider reported by the bound thread at setup, including after a settings update. When setup omits the provider, the request uses the connection default. Tests exercise offered model/effort validation, superseded requests, a newly opened native turn, writer cancellation, native refusal, early notifications and binding replacement. |
| Headless | Existing ACP setters use the native adapter. The headed mutation cannot fall through to headless ACP, and headless steer retains its text behavior. |

`core/target` holds local build products. The Rust verification used Cargo in offline mode. Gateway dependencies came from the local package cache with install scripts disabled. One package-manager invocation given `--offline` still attempted registry DNS and received `ENOTFOUND`. It was stopped. The focused Gateway tests used in-memory dispatch and a simulated WebSocket. The unrestricted suite includes tests that open listeners or launch fixtures and was excluded under the operator's service restriction.

The implementation run preceding the frozen handoff passed 310 Gateway tests across nine suites, Gateway typechecking and its package build. The Rust workspace compiled all test targets. Focused runs passed 48 Claude terminal, hook, observer and PTY checks, 11 Codex switch checks, eight Codex cancellation checks and 20 Core routing checks. Separate tests exercised typed and picker access through the same Core dispatch and the same golden request through Rust and Gateway. Rust formatting, architecture, test layout, harness boundaries and release identity passed. Regenerating the TypeScript contracts produced identical bytes.

An early staging attempt failed when Git could not create `index.lock` in read-only worktree metadata. The subsequent frozen handoff committed the headed picker implementation as `be6016d` on parent `771c997`. The independent review of that commit ran five Gateway suites (228 tests) and the diff, architecture, boundary and test-layout checks. Snapshot `130392b` was unavailable in this checkout. The prior routing design was checked against the supplied research and the local wire code.

## Limits

- A grant's created_at is millisecond time, not an authoritative occurrence id: a delete and regrant of the same grant within the same millisecond is not distinguished. Accepted limit; follow-up: authoritative grant occurrence identity.
- Claude can miss a short-lived confirmation dialog between screen samples. If the switch hook is absent and there is no fresh confirmation, GUI prompts may stay blocked even after the composer appears empty. Ordinary input submitted directly in the terminal can release the pause without confirming the model.
- The existing WebSocket `input.err` and `command.done` fields carry error strings and lose native JSON-RPC code and data. Strict HTTP ACP preserves the structured error.
- For compatibility, a peer that omits `nativeSessionId` can still project a stored model report. That omission cannot certify the current native root. Explicit null or mismatch suppresses the projection.
- Claude’s native `/model` may change the user-wide default. The picker discloses this risk. It provides no isolation or restoration of global configuration, and disclosure conveys no product or security approval.

## Live checks for the operator

Use a separate VM or container with its own Gateway, daemon, vendor credentials and working directory. Set the following environment on the **disposable daemon** as well as on its CLI before launching either agent. The examples use Bash.

```bash
scratch=$(mktemp -d)
export NEXUS_HOME="$scratch/nexus" CLAUDE_CONFIG_DIR="$scratch/claude" CODEX_HOME="$scratch/codex"
mkdir -p "$NEXUS_HOME" "$CLAUDE_CONFIG_DIR" "$CODEX_HOME" "$scratch/project"
cd "$scratch/project"
```

With the disposable Gateway and daemon ready, launch one agent at a time. Authenticate each vendor inside its disposable configuration. In the examples below set `GATEWAY` to that Gateway's origin, `TOKEN` to a controller bearer, and `SID` and `AID` to the launched session and agent IDs. Use the same functions for each disposable session.

```bash
models() {
  curl -fsS -H "Authorization: Bearer $TOKEN" \
    "$GATEWAY/api/v1/sessions/$SID/models?agentId=$AID" | jq .
}
switch_model() {
  jq -nc --arg s "$SID" --arg m "$1" --arg e "${2-}" \
    '{jsonrpc:"2.0",id:5,method:"_nexus/session/queue_model_switch",
      params:({sessionId:$s,modelId:$m} + (if $e == "" then {} else {effort:$e} end))}' |
    curl -fsS -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
      --data-binary @- "$GATEWAY/api/v1/sessions/$SID/acp?agentId=$AID" | jq .
}
```

### Claude Code

1. Run `nexus launch --name picker-claude --tui --detach claude`. Read `models` immediately and after one short reply. Check the initial absence of response evidence, the subsequently reported model ID, source and time, and the four alias entries. Check the actual resolved IDs and account entitlement against the native picker.
2. Choose an offered alias different from the reported model, for example `switch_model opus`. Watch the attached terminal and poll `models`. Verify one native command and the resolved model in `confirmed`. Send an ordinary prompt and compare the assistant transcript model with `reportedActive`.
3. During a long reply, submit two different aliases, first via the picker RPC and then by typing `/model <alias>` in the Gateway conversation. Verify no native command during the active turn. At the next idle boundary verify only the latest pending choice is submitted.
4. Repeat mid-conversation on a version that shows **Switch model?**. Attempt to send a prompt while the dialog is visible. Verify the prompt stays out of the dialog and status reports the terminal confirmation requirement. Approve manually, then repeat and dismiss manually. An approval requires fresh native evidence and dismissal alone must never produce confirmation. Repeat after resuming the same native session and on the explicit `--backend tmux` launch path.
5. Start another Claude session in the same disposable `CLAUDE_CONFIG_DIR` without a model override. Compare its default and the disposable settings before and after the first session's switch. This checks whether this Claude version saved a user-wide default. On a version without the switch hook, compare a changed, session-matched assistant transcript after manual selection with the reported confirmation source.

### Codex app-server

1. Run `nexus launch --name picker-codex --tui --detach codex`. Compare `models` with the logged-in app-server's visible `model/list` entries, including later pages, and with its actual supported efforts. For a raw protocol comparison, request `model/list {"limit":2,"includeHidden":false}` on an initialized disposable app-server connection. Repeat with `cursor` set to the returned `nextCursor` until `nextCursor` is null, then compare the ordered visible models and efforts with the Gateway. On a resumed thread using a different provider, include that thread's `modelProvider` on every raw page. Compare `reportedActive` with the same thread's setup model and effort.
2. During an active turn, queue an offered model and effort using `switch_model "$MODEL" "$EFFORT"`. Queue a different offered choice before starting another turn. Use Steer during the active turn and inspect the disposable native protocol trace. Neither steer nor the active turn should carry the pending override. The next Nexus prompt should produce exactly one `turn/start` with the final choice.
3. Compare `requested`, `sent.nativeTurnId` and `confirmed` with the native frames for the same thread. `thread/settings/updated` is configuration evidence. Repeat with the same model and effort and check that an absent settings notification produces no new confirmation. Send a later ordinary prompt without an override, then close and resume the disposable thread to check native persistence.
4. Submit `switch_model not-in-this-catalog` and an unoffered effort for a valid ID. Check the RPC error and subsequent `rejected.reason`. Verify the disposable thread settings remain unchanged and that a previously queued valid choice still applies.
5. If a real turn on the disposable account emits `model/rerouted`, compare its thread, turn, original model and destination with `modelSwitch.rerouted`. A turn with no reroute event cannot verify the vendor's emission of that event.

### Client visibility and access

Open the intended picker client against the disposable Gateway. Verify it renders `modelCatalog.options` and uses the advertised method, and shows the observed model separately from the requested choice. Try a read-only token and a viewer grant for the same session. The catalog read should succeed and the mutation should be denied. Switch sessions and ensure late status from the first session stays out of the second picker.

## Files changed

- [CHANGELOG.md](../CHANGELOG.md)
- [README.md](../README.md)
- [core/crates/harness/claude/src/lib.rs](../core/crates/harness/claude/src/lib.rs)
- [core/crates/harness/claude/src/native/hooks.rs](../core/crates/harness/claude/src/native/hooks.rs)
- [core/crates/harness/claude/src/native/mod.rs](../core/crates/harness/claude/src/native/mod.rs)
- [core/crates/harness/claude/src/native/model_catalog.rs](../core/crates/harness/claude/src/native/model_catalog.rs)
- [core/crates/harness/claude/src/native/model_reporting.rs](../core/crates/harness/claude/src/native/model_reporting.rs)
- [core/crates/harness/claude/src/native/model_switch.rs](../core/crates/harness/claude/src/native/model_switch.rs)
- [core/crates/harness/claude/src/native/transcript.rs](../core/crates/harness/claude/src/native/transcript.rs)
- [core/crates/harness/claude/tests/conformance.rs](../core/crates/harness/claude/tests/conformance.rs)
- [core/crates/harness/claude/tests/native_hooks.rs](../core/crates/harness/claude/tests/native_hooks.rs)
- [core/crates/harness/claude/tests/native_model_switch.rs](../core/crates/harness/claude/tests/native_model_switch.rs)
- [core/crates/harness/claude/tests/native_parsers.rs](../core/crates/harness/claude/tests/native_parsers.rs)
- [core/crates/harness/codex/src/app_server/client.rs](../core/crates/harness/codex/src/app_server/client.rs)
- [core/crates/harness/codex/src/app_server/jsonrpc.rs](../core/crates/harness/codex/src/app_server/jsonrpc.rs)
- [core/crates/harness/codex/src/app_server/mod.rs](../core/crates/harness/codex/src/app_server/mod.rs)
- [core/crates/harness/codex/src/app_server/model_catalog.rs](../core/crates/harness/codex/src/app_server/model_catalog.rs)
- [core/crates/harness/codex/src/app_server/model_switch.rs](../core/crates/harness/codex/src/app_server/model_switch.rs)
- [core/crates/harness/codex/src/app_server/protocol.rs](../core/crates/harness/codex/src/app_server/protocol.rs)
- [core/crates/harness/codex/src/app_server/provider_limit.rs](../core/crates/harness/codex/src/app_server/provider_limit.rs)
- [core/crates/harness/codex/src/app_server/transport.rs](../core/crates/harness/codex/src/app_server/transport.rs)
- [core/crates/harness/codex/src/app_server/turn_completion.rs](../core/crates/harness/codex/src/app_server/turn_completion.rs)
- [core/crates/harness/codex/src/lib.rs](../core/crates/harness/codex/src/lib.rs)
- [core/crates/harness/codex/tests/conformance.rs](../core/crates/harness/codex/tests/conformance.rs)
- [core/crates/harness/codex/tests/unit/app_server_client.rs](../core/crates/harness/codex/tests/unit/app_server_client.rs)
- [core/crates/harness/codex/tests/unit/app_server_jsonrpc.rs](../core/crates/harness/codex/tests/unit/app_server_jsonrpc.rs)
- [core/crates/harness/codex/tests/unit/app_server_model_switch.rs](../core/crates/harness/codex/tests/unit/app_server_model_switch.rs)
- [core/crates/harness/core/src/lib.rs](../core/crates/harness/core/src/lib.rs)
- [core/crates/nexus-contracts/fixtures/headed.model_switch.req.json](../core/crates/nexus-contracts/fixtures/headed.model_switch.req.json)
- [core/crates/nexus-contracts/src/headed_models.rs](../core/crates/nexus-contracts/src/headed_models.rs)
- [core/crates/nexus-contracts/src/lib.rs](../core/crates/nexus-contracts/src/lib.rs)
- [core/crates/nexus-contracts/tests/fixtures.rs](../core/crates/nexus-contracts/tests/fixtures.rs)
- [core/crates/nexus-pty/src/lib.rs](../core/crates/nexus-pty/src/lib.rs)
- [core/crates/nexus-pty/src/tmux.rs](../core/crates/nexus-pty/src/tmux.rs)
- [core/crates/nexus-pty/tests/slash_command_input.rs](../core/crates/nexus-pty/tests/slash_command_input.rs)
- [core/crates/nexus/src/daemon/app.rs](../core/crates/nexus/src/daemon/app.rs)
- [core/crates/nexus/src/daemon/claude_native_forwarder.rs](../core/crates/nexus/src/daemon/claude_native_forwarder.rs)
- [core/crates/nexus/src/daemon/daemon_ipc.rs](../core/crates/nexus/src/daemon/daemon_ipc.rs)
- [core/crates/nexus/src/daemon/pty_supervisor.rs](../core/crates/nexus/src/daemon/pty_supervisor.rs)
- [core/crates/nexus/src/daemon/routing.rs](../core/crates/nexus/src/daemon/routing.rs)
- [core/crates/nexus/src/daemon/routing_turn_exec.rs](../core/crates/nexus/src/daemon/routing_turn_exec.rs)
- [core/crates/nexus/src/daemon/services/acp_session.rs](../core/crates/nexus/src/daemon/services/acp_session.rs)
- [core/crates/nexus/src/daemon/slash_commands.rs](../core/crates/nexus/src/daemon/slash_commands.rs)
- [core/crates/nexus/tests/acp_session_method.rs](../core/crates/nexus/tests/acp_session_method.rs)
- [core/crates/nexus/tests/routed_acp_sessions.rs](../core/crates/nexus/tests/routed_acp_sessions.rs)
- [core/crates/nexus/tests/unit/claude_headed_models.rs](../core/crates/nexus/tests/unit/claude_headed_models.rs)
- [core/crates/nexus/tests/unit/command_worker.rs](../core/crates/nexus/tests/unit/command_worker.rs)
- [core/crates/nexus/tests/unit/pty_supervisor.rs](../core/crates/nexus/tests/unit/pty_supervisor.rs)
- [core/crates/nexus/tests/unit/slash_commands.rs](../core/crates/nexus/tests/unit/slash_commands.rs)
- [docs/composer-delivery.md](../docs/composer-delivery.md)
- [docs/rest-api.md](../docs/rest-api.md)
- [gateway/src/modules/pane/Composer.tsx](../gateway/src/modules/pane/Composer.tsx)
- [gateway/src/modules/pane/ConversationPane.tsx](../gateway/src/modules/pane/ConversationPane.tsx)
- [gateway/src/modules/pane/aguiConversation.ts](../gateway/src/modules/pane/aguiConversation.ts)
- [gateway/src/modules/pane/aguiWebSocketParity.test.tsx](../gateway/src/modules/pane/aguiWebSocketParity.test.tsx)
- [gateway/src/modules/pane/liveData.test.tsx](../gateway/src/modules/pane/liveData.test.tsx)
- [gateway/src/modules/pane/liveData.ts](../gateway/src/modules/pane/liveData.ts)
- [gateway/src/routes/agent.$handle.tsx](../gateway/src/routes/agent.$handle.tsx)
- [gateway/src/routes/api/conversation.prompt.test.ts](../gateway/src/routes/api/conversation.prompt.test.ts)
- [gateway/src/routes/api/conversation.prompt.ts](../gateway/src/routes/api/conversation.prompt.ts)
- [gateway/src/routes/api/v1/$.ts](../gateway/src/routes/api/v1/$.ts)
- [gateway/src/routes/api/v1/sessionAcp.test.ts](../gateway/src/routes/api/v1/sessionAcp.test.ts)
- [gateway/src/server/acp/authority.ts](../gateway/src/server/acp/authority.ts)
- [gateway/src/server/acp/session.ts](../gateway/src/server/acp/session.ts)
- [gateway/src/server/agui/ws.mjs](../gateway/src/server/agui/ws.mjs)
- [gateway/src/server/agui/ws.test.ts](../gateway/src/server/agui/ws.test.ts)
- [gateway/src/server/api/router.ts](../gateway/src/server/api/router.ts)
- [gateway/src/server/read/canonical.ts](../gateway/src/server/read/canonical.ts)
- [gateway/src/server/read/queries.ts](../gateway/src/server/read/queries.ts)
- [gateway/src/shared/modelSwitch.ts](../gateway/src/shared/modelSwitch.ts)
- [gateway/src/shared/types/contracts.gen.ts](../gateway/src/shared/types/contracts.gen.ts)
- [testing/headed-model-picker.md](../testing/headed-model-picker.md)
