# Canonical agent resume (T-798)

Status: implementation contract; runtime qualification pending. T-795 and T-663 are follow-up consumers, not implemented endpoints or mode transitions here.

Before this change, `nexus resume` resolved AttachRevivePlan.session_id, discarded it and submitted only a SpawnRequest through harness.launch. Daemon launch then guessed an existing identity using mutable name/native-key/transport heuristics; a miss reached new_session_id. Headed OpenCode does not opt into that heuristic at all. A native conversation selector must not decide canonical Nexus identity.

## Exact route

The durable command kind is `harness.revive`, mapped to daemon method `revive`. Its typed request is `{ sessionId }`, with unknown fields rejected; response reuses `{ sessionId }` and must equal the requested canonical ID. No native ID, mutable name, argv, cwd, backend or initial prompt may override this request. The daemon reads the exact stored session and calls the existing `explicit_resume_row` two-stage lifecycle under ExplicitOperatorResume authority. Agent identity, canonical Nexus SID, persisted conversation and transport stay intact; provider-native IDs remain fields/provenance.

This operation is verified human-admin/operator only, checked before payload parsing or target lookup. It uses the existing command journal and isolated harness-launch worker lane, not a blocking general-control handler or second process supervisor. CLI resume submits its captured canonical session, rejects any replacement SID as an identity failure and never writes an attach event or injects a wake turn. A missing/foreign/unresumable target fails rather than falling through to fresh launch.

Existing explicit ACP resume already refuses a fresh-session fallback on native resume failure. An explicit cold ACP resume requires a stored native conversation even if ordinary automatic bootstrap could open a history-free session. The operator path refuses that bootstrap fallback. Explicit headed resume first validates durable native evidence with the harness-owned resume planner under the lifecycle lease; Codex cannot substitute a latest rollout when its stored key is missing, and Hermes cannot claim an observer for a rootless explicit resume. Automatic cold bootstrap/adoption remains a separate policy. Existing source/ownership/model/draft/stop fences remain authoritative.

Cold headed validation follows existing live-binding, mux-owner and unsupported-program decisions; it must not replace their precise success or refusal with an unrelated missing-key error. Codex, Claude, agy and Hermes explicitly implement exact native-key planning, alongside OpenCode's existing policy. Their shared opaque selector checks agreement and bounded, nonempty keys; it does not opt unknown harnesses into resume or establish Nexus ownership. The daemon retains binding/capsule owner checks. Claude/agy launch tails consume the validated key, including binding-only evidence, rather than reselecting a different native conversation afterward.

No session-move event is needed for ordinary resume: the response and existing runtime events remain on the same canonical SID. A genuinely unsupported transition cannot silently mint a new SID. Any later deliberate move would need a separate reviewed old→new contract before Lens follows it.

## Downstream scope

T-795 will expose operator-only Gateway Restart/Stop/Resume against this same canonical target/service. Restart must reuse T-654 idle/draft guards, await a clean exit and resume the same conversation; endpoint and operation states are not implemented in T-798.

T-795 daemon kinds (verified human operator only, checked before parsing, strict `{ sessionId }`):
- `harness.restart` → method `restart` (harness-launch lane): the `harness.switch_mode` path forced to cycle in the runtime's current mode (same idle wait, teardown guards, epoch fence and exact-session respawn); returns `SwitchModeResponse` with `switched: true` when a live runtime cycled. A stopped runtime is revived as a same-mode switch (`switched: false`).
- `harness.stop` → method `stop` (control lane): the `admin.remove --kill` path selected by exact session (operator-stop record, teardown, offline, native-session archive) that keeps access grants, emits the `stopped` lifecycle instead of `agent.removed`, and returns `RemoveResponse { status: "stopped" }`.

T-663 will reuse the same identity/lifecycle authority for headed↔headless transition after Vega's study and per-harness conversation compatibility are reviewed. Transport conversion is not implemented by T-798.

nel's Lens contract: keep its selected canonical session ID after a successful resume; display the server result only if it matches that ID. Native root/model evidence may refresh inside that identity. Do not select a new native conversation as a Lens runtime or use current-tab state as lifecycle authority.

## Qualification requirements

CLI headed/OpenCode and ACP requests preserve exact sessionId and use harness.revive, not harness.launch; replacement response is rejected; no attach/prompt side effect. Daemon guards reject unauthenticated/agent callers before lookup and refuse absent/non-agent targets without creating rows. Exact resume must retain AID/SID/native-root association and avoid the fresh launch path. Existing launch/import and explicit transport-conversion semantics remain separate.
