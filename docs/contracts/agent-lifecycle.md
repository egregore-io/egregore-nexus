# Canonical agent resume (T-798)

Status: implementation contract; runtime qualification pending. T-795 and T-663 are follow-up consumers, not implemented endpoints or mode transitions here.

Before this change, `nexus resume` resolved AttachRevivePlan.session_id, discarded it and submitted only a SpawnRequest through harness.launch. Daemon launch then guessed an existing identity using mutable name/native-key/transport heuristics; a miss reached new_session_id. Headed OpenCode does not opt into that heuristic at all. A native conversation selector must not decide canonical Nexus identity.

## Exact route

The durable command kind is `harness.revive`, mapped to daemon method `revive`. Its typed request is `{ sessionId }`, with unknown fields rejected; response reuses `{ sessionId }` and must equal the requested canonical ID. No native ID, mutable name, argv, cwd, backend or initial prompt may override this request. The daemon reads the exact stored session and calls the existing `explicit_resume_row` two-stage lifecycle under ExplicitOperatorResume authority. Agent identity, canonical Nexus SID, persisted conversation and transport stay intact; provider-native IDs remain fields/provenance.

This operation is verified human-admin/operator only, checked before payload parsing or target lookup. It uses the existing command journal and isolated harness-launch worker lane, not a blocking general-control handler or second process supervisor. CLI resume submits its captured canonical session, rejects any replacement SID as an identity failure and never writes an attach event or injects a wake turn. A missing/foreign/unresumable target fails rather than falling through to fresh launch.

Existing explicit ACP resume already refuses a fresh-session fallback on native resume failure. For an established chat, an explicit cold ACP resume requires a stored native conversation even if ordinary automatic bootstrap could open a history-free session. The operator path refuses that bootstrap fallback. Explicit headed resume first validates durable native evidence with the harness-owned resume planner under the lifecycle lease; Codex cannot substitute a latest rollout when its stored key is missing, and Hermes cannot claim an observer for a rootless explicit resume. Automatic cold bootstrap/adoption remains a separate policy. Existing source/ownership/model/draft/stop fences remain authoritative.

A fresh launch without input, a resume selector or extra arguments records that it awaits its first message. For Claude, Codex, OpenCode and Antigravity ACP sessions and headed Claude, this marker allows opening an empty chat under the same identity before the provider has saved a conversation. Explicit native targets, recorded turns or evidence of Claude transcript content prevent this path. A nonzero transcript cursor counts even after truncation. An empty ACP restart requires a matching runtime and refuses to discard a model selection bound to the old conversation. The first user input retires the marker. A failed lookup never establishes that a chat is empty.

The first probe confirming an exited process retires its binding under the lifecycle lease and marks it offline. Existing bounded recovery still applies. A live but stalled process keeps its binding.

When a stopped ACP agent fails to load its saved conversation, the operator stop stays in
effect. Incoming messages cannot wake the agent into a fresh conversation. Retrying Resume
uses the same saved conversation. A successful bind clears the stop under the lifecycle lock.

Cold headed validation follows existing live-binding, mux-owner and unsupported-program decisions; it must not replace their precise success or refusal with an unrelated missing-key error. Codex, Claude, agy and Hermes explicitly implement exact native-key planning, alongside OpenCode's existing policy. Their shared opaque selector checks agreement and bounded, nonempty keys; it does not opt unknown harnesses into resume or establish Nexus ownership. The daemon retains binding/capsule owner checks. Claude/agy launch tails consume the validated key, including binding-only evidence, rather than reselecting a different native conversation afterward.

No session-move event is needed for ordinary resume: the response and existing runtime events remain on the same canonical SID. A genuinely unsupported transition cannot silently mint a new SID. Any later deliberate move would need a separate reviewed old→new contract before Lens follows it.

## Downstream scope

T-795 will expose operator-only Gateway Restart/Stop/Resume against this same canonical target/service. Restart must reuse T-654 idle/draft guards, await a clean exit and resume the same conversation; endpoint and operation states are not implemented in T-798.

T-795 daemon kinds (verified human operator only, checked before parsing, strict `{ sessionId }`):
- `harness.restart` → method `restart` (harness-launch lane): the `harness.switch_mode` path forced to cycle in the runtime's current mode (same idle wait, teardown guards, epoch fence and exact-session respawn); returns `SwitchModeResponse` with `switched: true` when a live runtime cycled. A stopped runtime is revived as a same-mode switch (`switched: false`).
- `harness.stop` → method `stop` (control lane): the `admin.remove --kill` path selected by exact session (operator-stop record, teardown, offline, native-session archive) that keeps access grants, emits the `stopped` lifecycle instead of `agent.removed`, and returns `RemoveResponse { status: "stopped" }`.

T-663 will reuse the same identity/lifecycle authority for headed↔headless transition after the architecture study and per-harness conversation compatibility are reviewed. Transport conversion is not implemented by T-798.

nel's Lens contract: keep its selected canonical session ID after a successful resume; display the server result only if it matches that ID. Native root/model evidence may refresh inside that identity. Do not select a new native conversation as a Lens runtime or use current-tab state as lifecycle authority.

## Qualification requirements

CLI headed/OpenCode and ACP requests preserve exact sessionId and use harness.revive, not harness.launch; replacement response is rejected; no attach/prompt side effect. Daemon guards reject unauthenticated/agent callers before lookup and refuse absent/non-agent targets without creating rows. Exact resume must retain AID/SID/native-root association and avoid the fresh launch path. Existing launch/import and explicit transport-conversion semantics remain separate.

## Conditional native recovery (T-636)

An optional external operator policy must not call explicit Resume after a read: Resume deliberately clears operator Stop. Instead, operator-only daemon `recoverySnapshot` accepts strict `{ sessionId }` and returns `{ agentId, sessionId, revision, desired, status, resumable }`. Desired state is `running|operator_stopped|unmanaged`; native owner status is `running|exited|unverified`. Missing/uncertain ownership cannot authorize recovery. These are lifecycle facts, not an external scheduling policy.

The Gateway exposes the exact node-local read at `GET /agents/:agentId/recovery?sessionId=...`, verifies that the session belongs to the path agent before the daemon query, and rejects foreign/malformed daemon evidence. Human admin/operator `agent:lifecycle` authority is checked before body/target/intent reads. Ordinary/system agents and remote devices do not gain this authority.

`POST /agents/:agentId/lifecycle` additionally accepts strict `{ sessionId, action: "recover", expectedRevision }`. Expected revision is a positive non-exhausted JavaScript-safe integer; it is forbidden on ordinary Stop/Restart/Resume bodies. Enqueue kind `harness.recover` maps to strict daemon `{ sessionId, expectedRevision }`; response remains exact `{ sessionId }`. The usual idempotency domain and lifecycle status endpoint apply (`recover`: queued/resuming/resumed/failed/cancelled/unknown).

The existing lifecycle/spawn lease and publication revocation fence atomically check unchanged desired-running intent, exact identity, native absence and no replacement. Conditional recovery never clears Stop or resets a budget, and a newer Stop wins even after native open begins. Native restoration uses the existing same-conversation pipeline without synthetic input/turns. Retry schedules and budgets are optional-tool state; T-880 boot behavior remains separate. Existing peer forwarding has no new conditional operation and refuses unsupported actions, so a linked call cannot degrade conditional recovery to explicit Resume.

A lost HTTP receipt retains its original idempotency key and expected revision. The claim may have advanced intent itself; that alone does not prove a newer operator action or license a second key. A later key requires the prior accepted command to be reconciled or definitively rejected. Invalid/exhausted neutral metadata fails conditional recovery closed without blocking explicit Stop, boot or their durable intent records.
