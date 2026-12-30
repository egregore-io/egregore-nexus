# Changelog

## Unreleased

### Added
- Nexus preserves [silent boot recovery and fenced native lifecycle](docs/runtime-supervision.md).
  The optional [harness-readiness operator tool](integrations/harness-readiness/README.md) owns
  opted-in steady-state recovery and durable retry windows; operator-stopped agents stay down.
- For busy-input authority, adapter mechanisms and separate live qualification, see
  [Busy input delivery](docs/contracts/busy-input-delivery.md).
- Linked-node DMs recover lost receipts using their original durable delivery ID; unresolved outcomes
  are [reported as uncertain](docs/nexus-link.md#lost-dm-receipts), not as non-delivery.
- Linked nodes can message and reply to each other's agents without peer grants. A link created
  from your invite needs no separate approval. See [peer pairing](docs/nexus-link.md) for setup
  and compatibility; Talk/Owner session controls and MCP Hub ACLs remain separate.
- Plugins can name hooks in their manifest: `message.accepted` after a message and `data.saved` after another plugin has saved. Nexus calls them itself, also while the Gateway is off. See [Hooks for plugins](docs/hooks.md#hooks-for-plugins).
- Hooks after a message say which message a reply answers.
- Plugins with a store of their own can say up to where they have saved (`savedPosition`), and local programs can subscribe to `data.saved` on the socket of Nexus. See [Hooks for plugins](docs/hooks.md#listening-from-another-program).
- The SDKs resolve a name or ID to one route with `identities`, say who the caller and the operator
  are, and send by ID with `send(route, text)`. `nexus resolve <name>` and
  `GET /api/v1/identities/resolve` give the same answer, linked computers included, and
  `nexus whoami` shows the caller's durable ID.
- The Lens store keeps ordered attachment references with discussion entries.

### Changed
- The Lens store in Nexus (`lens.store.*`, `/api/v1/lens/store/*`) is closed: calls answer "not available", and its database is no longer created.

### Fixed
- You can read previously saved chats with the Gateway off, even if your recordings are in a custom folder. If Nexus cannot read the archive, it shows an error. While the Gateway is off, new chats and replies are not saved yet.
- The first confirmed process exit takes the agent offline and prompts report the exit.
- An automatic wake can no longer start a fresh conversation after a stopped ACP agent fails to resume.
- Claude background commands leave the running list when their completion is queued. Command counts stay separate from subagent lists.
- The daemon releases pending Gateway hook requests when the message check times out or is cancelled.
- The Gateway keeps waiting while a first start prepares plugin storage, instead of exiting after ten seconds.
- On Windows, permission requests and questions from agents reach the Gateway, and answers return to the agent.
- When permission requests cannot be read, the Gateway answers 503 `hook_decisions_unavailable` instead of an empty list, and session sockets send `acp.requests.unavailable`.
- A message is no longer typed into a headed agent's terminal a second time while the program is
  not reading or painting. Nexus asks the proxy, the program's own file and the recording first; if
  none of them knows, the sender hears that it is not known whether the message arrived.
- Nothing is typed behind the rest of an earlier message that could only be cleared in part.
- An answer keeps the ID it was given out with first. Later copies of it name their own IDs in
  `aliases`, live and in the saved history, and a prompt row from Claude carries the ID of the
  message that was sent.
- What an agent finished while Nexus was down is recorded too: output read back before the Gateway has
  reconnected waits for it, for up to two minutes.
- A Claude agent's turn ends with its Stop hook, also when helpers or background commands go on and
  when Claude changed the turn's prompt ID in between. A stop after that is answered as idle.
- Changing the model or effort of a Claude agent in a terminal now submits the command instead of
  leaving it in the input line. A change that cannot be made takes its command back out.
- A message held for a model change that then fails reports that it was not sent, and why, instead
  of an unknown delivery outcome.
- Paired devices can read Lens data and follow changes. Writes require a message or operate grant.
- Allow cold agent launches 90 seconds to return the daemon result, including sign-in refusals.
- Lens store batches accept bounded multi-row inserts and upserts under one revision guard.

## [0.3.0]
### Changed

- Ship the PACT recorder separately. Native npm staging now omits recorder sources by default. See [installation and build pins](docs/distribution.md#optional-pact-recorder).

### Fixed

- Refresh the tool list when a memory provider reconnects before an existing MCP session opens its event stream.
- Restore local operator takeover of a session held by an external process.

- Preserve the Rust recorder path during Gateway hook startup so history and recording requests can load.

- Let pending phone downloads drain after the Gateway closes a TLS session.
  Respect tunnel backpressure when timing Lens asset reads.

- Recognize tall Antigravity task trays after a turn ends and report structural
  reasons for unrecognized trays without logging terminal content.

- PACT recorder confirmations now identify the local operator on daemon IPC
  while retaining the target session on the delivery event.
- Headed agy recognizes tall running-task trays during busy turns. Queued DMs
  await acceptance, and repeated delivery holds now escalate on the fifth retry.

### Added

- Added an isolated six-agent Gateway launch, restart and recording check via `scripts/nexus-sandbox acceptance`.
- DM recency is available in one read for cross-device agent ordering.
- Android Lens can complete a fresh owner passkey login in a browser and return
  a single-use, one-minute S256-bound code to the app (T-1302).

- Serve the optional Lens desktop workbench at `/lens/` over the Nexus relay.
  The owner's Gateway checks the paired passkey session for every asset and the
  live WebSocket. Scoped device grants do not grant Lens access (T-1300).
  The phone connection uses native WebSocket keepalives. Browsers can reuse
  fingerprinted Lens assets privately between visits.
- Optionally refuse agy launch and resume when `agy login --status` does not confirm the
  node's `NEXUS_AGY_EXPECTED_ACCOUNT` (T-1291).
- Give a privileged agent (a local agent with its own credential and the admin tier granted
  through the keyring) the operator's authority: session stop, restart (keeping the session),
  resume, recover and switch, send-now, MCP grants and ACL, roles, terminal attach and system
  identity control. Daemon stop, shutdown and restart, agent delete and remove, tier grants,
  approval mode and acts as the human stay with the human operator (T-1296).
- Ship matched headless ACP bridges for Claude and Codex. Check installed CLI
  compatibility on launch and resume, including native ACP for agy, OpenCode
  and Hermes. Keep explicit adapter and PATH overrides (T-1294).
- Share a durable consumer ledger across pull clients, legacy topics and native
  harness adapters. Add node-addressed byte envelopes, expiring leases, per-consumer
  dead letters and keyed ephemeral status subscriptions through the Gateway (T-1293).

- Add an optional operator harness-readiness integration with per-agent retry windows,
  persistent uncertain-command keys and existing memory settings. Expose neutral exact-runtime
  intent snapshots and conditional recovery that respects newer Stop/replacement intent.
  Keep silent boot recovery in Nexus and move steady-state restart policy outside it (T-636).

- Expose a trusted opt-in ACP channel on an already running headed Hermes
  session. A prompt settles from its own native Hermes result after its
  published text, not from an unrelated display update (T-1212).
- Add read-only `nexus plugin status egregore.proxy --json` over authenticated
  daemon IPC and a reduced, restored historical grant/Control v1 health reader.
  No setup, registration, epoch authoring or activation ships; production ready
  remains unreachable until separately reviewed wiring exists.

- Add an opt-in shared Chrome DevTools MCP provider with caller-owned pages,
  generation-fenced cleanup and Nexus MCP grant checks. Keep native versions and
  real-browser qualification separate from synthetic provider tests.

### Fixed

- Desktop agents follow the active CLI across upgrades and rollbacks.

- Prevent daemon startup in a copied home from signalling another daemon’s agents. Removed the machine-wide ACP orphan sweep.
- Retire interrupted dispatches and prefer exact Claude receipts across hook sources.
- Reconcile Lens dispatches after Claude expands tabs or a serialized ACP request
  reaches the proxy without its client message ID (T-1897).

- Keep headed Claude mail moving when a clipped session title makes approval
  wording in an earlier reply or the paste look like an open dialog (T-1298).

- Settle headed Antigravity ACP prompts when the first native input receipt has
  second-precision timing or arrives after its own Stop was projected (T-1216).

- Keep ordinary mail queued while an adopted Codex turn or unresolved archive
  restoration blocks launch-config reconciliation. Deliver after reconciliation,
  instead of reporting known-unsent mail as a terminal error (T-1197).

- Install the bundled `nexus-bus` skill for headless Antigravity (`agy`) ACP sessions
  in the workspace when the Nexus MCP bridge is configured. Preserve existing workspace
  skills and bootstrap opt-outs without changing permission policy (`T-771`).
- Restore headed Antigravity (`agy`) MCP Hub `nexus-bus` tool loading (`T-1135`):
  - Launch-local `agy` plugins now connect to Nexus MCP Hub via stdio `nexus mcp-proxy --url <hub_url>`
    reading `NEXUS_MCP_TOKEN` from the inherited process environment (zero bearer tokens on disk or in
    `argv`), instead of HTTP `${NEXUS_MCP_TOKEN}` headers that `agy` does not expand.
  - Per-session launch-local `agy` plugin folders now use a compact deterministic kebab-case name
    `nx-<8hex>` (with `"version": "1.0.0"` in `plugin.json`) so tool names `mcp_nx-<8hex>_nexus-bus_<tool>`
    fit within `agy`'s 64-character tool-name limit. Stale legacy `nexus-bridge-<session>` directories
    are cleaned safely on launch/resume, and existing operator `deny`/`ask` permission rules targeting
    `nexus-bridge-*` or `nexus-bridge-<session>_nexus-bus` are preserved as launch-local aliases for
    `nx-<8hex>_nexus-bus` without mutating global or custom settings files.
  - `nexus-mcp-hub` now returns `202 Accepted` with an empty body for authenticated JSON-RPC
    notifications (such as `agy`'s `notifications/roots/list_changed`), and `nexus mcp-proxy`
    suppresses unsolicited responses to notifications on stdout.

- Keep headed Claude model and effort changes queued while the current turn is open or
  its native boundary is unverified. A blocked composer after verified idle reports that
  nothing was sent, rather than claiming Claude rejected the model.

### Changed

- Preserve committed peer DM receipts when receiver injection later fails. Return a separate,
  sanitized, exact-sender notification with durable report retries; never replay the original DM.

- Recover linked-node DM receipts after socket replacement or an RPC timeout using the original
  durable delivery ID. Unresolved receipts report delivery uncertainty rather than non-delivery;
  redundant outbound dials no longer replace a healthy peer connection.

- Group the messaging commands under `nexus msg`: `dm`, `post`, `reply`, `publish`, `send`,
  `notify`, `read`, `history`, `search`, `listen`, `threads`, `topics`, `subscribe`, and
  `unsubscribe`. Add `nexus thread list` as the canonical thread lister (`nexus msg threads` is an
  alias). The top-level forms keep working with identical flags and output as hidden aliases.
  Agent skills and daemon hints now name the `nexus msg` forms.
- Install only the matching native CLI/daemon package through exact-version npm optional
  dependencies instead of downloading all five platforms. Preserve the native path used by
  existing services and the 0.2.3 updater; verify platform, version and binary digest before use.
- Build native releases with ThinLTO and one codegen unit while retaining optimization level 3
  and unwind support. Bundle Gateway runtime JavaScript and keep UI libraries out of its headless
  dependency graph; install only the selected libsql native binding.

- Repair existing macOS LaunchAgent and Linux systemd definitions on the first ordinary command
  after an npm upgrade, including edited service paths. Pin the Gateway's installed Node/script
  and wait for real daemon IPC readiness before completing restarts or update verification.

- Peer linking requires the minimum link protocol introduced in Nexus 0.2.3. Older links
  remain listed as needing renewal; update both nodes and create a new invite. Later releases
  sharing this protocol remain compatible.

- On Linux without a systemd user manager, the complete npm package starts the daemon and Gateway
  on first launch. Global npm install configures new Bash and Zsh terminals. Harness executables, including
  Claude Code, are installed separately.

- Linked-node DMs, replies and shared-thread messaging no longer require peer grants. Own
  invites establish approved links directly; grant administration and launch sharing flags
  are removed. Talk/Owner modes, Hub ACLs and local admin checks remain unchanged.

### Added

- Choose per-peer agent visibility with `nexus link invite --visibility all|none|<list>`
  and change it later with `nexus link visibility <peer> <selection>`. Lists accept local
  agent names, IDs and existing Nexus admin groups; the default is all. Hidden agents are
  omitted from that peer's roster and return recipient-not-found for incoming DMs.
  Change an explicit list with `nexus link visibility <peer> --add <list>` and
  `--remove <list>` (repeatable); removing while visibility is all is refused.
- Rename the Python SDK to the shared namespace: import `egregore.nexus` (was
  `egregore_nexus`), distribution `egregore-nexus` (was `egregore-nexus-sdk`), with no
  compatibility alias. The Gateway hook runner now launches `-m egregore.nexus.hooks.runner`,
  so the SDK installed in the hook interpreter must be upgraded together with the Gateway.
  Add the lazy `Nexus(url=..., token=...)` entry point and the default `nexus` client.

- Add typed Nexus session extension calls to the JavaScript and Python SDK channel clients:
  send queued now, background task, queue snapshot and mutate, advertised-extension discovery,
  and typed reception and request-settled facts. Wire shapes only; no retry or policy.
- Add `nexus launch --fresh` and the `freshName` spawn identity policy: a fresh-only launch
  is refused with `DUPLICATE_NAME` before anything starts when the requested name already
  belongs to any agent or session, instead of silently reusing that identity.

- Discover headed Claude Code's real per-account model catalog and per-model effort levels
  from the installed `claude` CLI via its non-LLM `stream-json` `initialize` control handshake
  (`source: "claude.cli.initialize"`, cached per binding, fail-closed on probe failure with
  zero hard-coded aliases), support per-agent `/model` + `/effort` switching (with effort-only
  fast path, warm-cache dialog confirmation, `statusline.json` live `reportedActive` with
  same-snapshot `effort` and `choiceId`, and `--model`/`--effort` revive persistence without
  setting `CLAUDE_CODE_EFFORT_LEVEL`), and expose the uniform `effortAvailability` contract
  across Claude, Codex, Antigravity, OpenCode, Hermes, and Gateway `GET /api/v1/sessions/:id/models`.
- Implement unified T-341 hook capabilities, record-first `HookRecordPort` auditing, and
  elicitation alignment for Codex across headed/app-server and headless ACP modes:
  `CodexHarness::hook_capabilities` now declares verified standard ACP v1 capabilities (and
  honest `Unavailable`/`Impossible` gaps), `BrokeredApprovals` persists body-free observed
  (record-before-offer, failing closed on append error) and settled approval records via
  `OneShotPermissionResponder`, `spawn_codex_forwarder_with_hooks` records body-free main-thread
  lifecycle listener events (`thread/started`, `turn/started`, `turn/completed`, `error`,
  `thread/compacted`) and settled `item/tool/requestUserInput` elicitation audits with Codex
  `threadId`/`turnId` provenance under the canonical Nexus `session_id`, and `PtySupervisor`
  wires the daemon `HookDecisionBroker` into `BridgeLaunchOptions.hook_records`.
- Implement unified harness hook capabilities (`Harness::hook_capabilities`) and body-free
  `HookRecordPort` lifecycle recording for OpenCode (`OpenCodePluginBridge`), Hermes
  (`HermesGatewayBridge`), and headless ACP `AcpEngine` (`session/opened`, `turn/started`,
  `turn/completed`, `turn/error`, and coarse `session/update` transitions without per-token
  delta flooding), using standard ACP v1 mappings, bounded non-blocking append timeouts,
  per-instance unique occurrence IDs, and honest `Unavailable` / `Impossible` declarations for
  unwired vendor surfaces (`T-341` Slice C).

- Add configurable per-agent and per-harness memory limits (`MemoryHigh=2G` / `MemoryMax=3G`
  defaults, normalized to canonical decimal bytes for `systemd-run --user --scope` across headed
  `nexus-mux`, `codex app-server`, and headless ACP owners) and launch env overrides (`agy`
  defaults `GOMEMLIMIT=1500MiB`, `GOGC=50`), backed by `nexus.toml` + atomic
  `$NEXUS_HOME/agent-memory.json` overlay and exposed over
  `GET/PUT /api/v1/admin/settings/agent-memory` with `next_natural_restart` application. See
  `docs/rest-api.md` and `docs/runtime-supervision.md`.
- Add configurable per-agent and per-harness memory/task limits (`MemoryHigh=2G` / `MemoryMax=3G`
  defaults, optional `TasksMax`, normalized to canonical decimal bytes for
  `systemd-run --user --scope` across headed `nexus-mux`, `codex app-server`, OpenCode plugin,
  Hermes gateway, and headless ACP owners) and launch env overrides (`agy` defaults
  `GOMEMLIMIT=1500MiB`, `GOGC=50`, plus `agyGoMemLimit`), with per-agent `inherit` / `custom` /
  `none` modes backed by `nexus.toml` + atomic `$NEXUS_HOME/agent-memory.json` overlay and
  exposed over `GET/PUT /api/v1/admin/settings/agent-memory` and per-agent
  `GET/PUT/DELETE /api/v1/admin/settings/agent-memory/agents/:agentId` with `next_natural_restart`
  application. See `docs/rest-api.md` and `docs/runtime-supervision.md`.

- Keep managed harnesses supervised after silent startup; preserve recovery backoff,
  caps and operator stops, and project independent runtime supervision health.

- Activate configured per-lane outbound hooks in both Gateway launchers, with
  canonical agent identity, durable audit/delivery recovery, secret-free diagnostics
  and fail-closed startup/shutdown. Preserve raw Hot Cache evidence and independent
  nonblocking consumers. Validate partial hook-verdict migrations before advancing
  their schema marker. See `docs/gateway-outbound-hooks.md`.

- Add a default-denied, explicit initial-launch authentication channel on the isolated ACP
  source branch, with checked process ownership, one-shot original-launch promotion and
  Python/JavaScript intent selection. This does not enable installed services automatically.

### Fixed

- `nexus update` keeps the first failed step when an update fails. Text output, `--json`, and
  `update-receipt.json` report its stage, affected service, and a fixed credential-safe diagnostic
  as `error.cause`, and report a failed rollback step separately as `rollback.failure`. Exit codes,
  error codes, and the recovery command are unchanged.
- Preserve Stop-then-Delete and repeated offline cleanup using distinct untracked/uncertain
  teardown outcomes; finish shared Stop with dead viewers and guard direct shutdown detach.

- Keep shared Codex viewers and agent metadata when native Stop cannot be confirmed; propagate
  failure through supervisor and operator removal/deletion instead of reporting success.

- Fence shared Codex session input until exact native interruption settles, preserving sibling
  sessions and refusing uncertain in-flight starts instead of reporting a completed Stop.
- Keep ordinary headed delivery free of Escape navigation: busy main composers
  retain native queue admission while real subagent views defer without keys.
  Declare composer queue, native steering and Nexus main-turn queue independently
  per adapter; live provider qualification remains required (T-543).
- Fence terminal snapshot/live-output handoff to prevent duplicate repaint bytes, and preserve
  synchronized-output boundaries and clean scroll/origin/rendition state on snapshot replay
  (T-944). See `docs/contracts/terminal-snapshot-handoff.md`.
- Recognize matched native Stop completion for ACP and headed Claude/Antigravity, and wake
  Gateway immediately to refresh the existing stamped queue observation instead of waiting
  for its periodic refresh. Keep acknowledgment separate from native idle evidence and add
  non-secret timing diagnostics. See `docs/contracts/stop-observation.md` (T-937).
- `nexus attach` never launches, revives or resumes a runtime. A stopped, dead or headless
  target now exits non-zero without submitting any daemon command and points to the explicit
  `nexus resume`; previously attach submitted a name-resolved headed launch for it.

- Preserve the canonical Nexus session ID on explicit operator resume by routing the exact
  stored target through the shared lifecycle instead of a name/native-key launch heuristic.

- Resolve every harness (`claude`, `codex`, `opencode`, `agy`, `hermes`) across headed and headless
  modes to the user's installed CLI via a shared launch-context (`cwd` + `env`) canonical
  executable resolver (`NEXUS_<HARNESS>_BIN` and standard aliases `CLAUDE_CODE_EXECUTABLE`,
  `CODEX_PATH`, `NEXUS_ANTIGRAVITY_BIN`, failing closed on relative/missing overrides, then strict
  left-to-right `PATH` scan preserving POSIX empty `PATH` components as launch `cwd`). Remove
  pinned `@0.58.1` / `@1.1.2` `npx -y` ACP bridge defaults in favor of user-installed
  `claude-agent-acp` / `codex-acp` on `PATH` (with explicit `NEXUS_*_ACP_CMD` and opt-in
  `NEXUS_*_ACP_PACKAGE`, ignoring empty overrides), resolve and inject the user's host `claude`
  executable (`CLAUDE_CODE_EXECUTABLE`) as-is on every `ClaudeAdapter::new` open/resume including
  custom `NEXUS_CLAUDE_ACP_CMD` launches (enforcing a minimum version only when declared in the
  resolved adapter's `package.json` metadata via a bounded, cancellation-safe process-group
  preflight before spawn), fix OpenCode's inverted `PATH` precedence, make Windows Codex fallback
  resolution arch-aware, use cross-platform `std::env::join_paths` for runtime `PATH` construction,
  and remove hard-coded developer tool paths from Gateway test fixtures (`T-668`, `T-799`).
- Reconcile metadata-only agent orphans, report ambiguous metadata names as `400`, reject non-object
  direct RPC replacements without changing the revision, and distinguish cold metadata upstream
  failures (`502`/`503`) from known missing agents (`404`) while preserving cached reads (`T-646`).

- Preserve sibling agent metadata fields with atomic recursive merge patches, canonical durable
  agent reads, monotonic revisions and `ETag`/`If-Match` stale-write rejection (`412`), including
  agents without a live runtime. Explicit full replacement remains available (`T-646`).
- Point headless Claude ACP (`@agentclientprotocol/claude-agent-acp`) at a verified host `claude`
  executable (`CLAUDE_CODE_EXECUTABLE`, numeric core `>= 2.1.290`) resolved as a canonical absolute
  path in the agent's launch context (`cwd` + `env`) and checked via a bounded, cancellation-safe
  process-group preflight before spawn; fail closed on missing, relative, or legacy binaries while
  keeping explicit `NEXUS_CLAUDE_ACP_CMD` operator overrides as an intentional bypass (`T-668`).
- Adopt surviving legacy `mux v1` hosts with daemon-fenced ordinary prompt delivery and automatic upgrade to `mux v2` on natural restart, while keeping `v2`-only host-fenced controls fail-closed on `v1`.
- Recognize AGY mode hints when a running-task tray or `esc to cancel` footer appears below the composer so automated prompts submit once without triggering a clear loop.
- Recognize AGY mode hints when the shortcuts footer wraps and back off repeated
  unwritten prompt retries.
- Preserve human drafts after attempted clear writes, including delayed repaints
  and errors; skip recovery only when no write was attempted.
- Refund only this supervisor’s interrupted launch claim at shutdown; retain
  earlier-controller and known-failed attempt budgets across repeated drains.

- Dispose the exact unpublished ACP adapter when ordinary restore is cancelled
  during open or native-id acquisition, without touching a newer binding.

- Retain failed-attempt accounting when a newly adopted harness is rebooted
  before native stability is proven; adoption alone cannot renew its budget.

- Bound the silent supervisor shutdown refund checkpoint so a held identity writer
  cannot deadlock daemon shutdown; retain uncertain claims for reconciliation.

- Continue silent, paced harness recovery after transient launch failures exhaust the
  immediate restart budget. Retain the cooldown across daemon restarts and honor
  operator stops without sending probe prompts or replaying failed deliveries.

- Clear a stale Gateway recording-buffer warning when the latest admitted write
  for that session commits. Rejected events are still logged and not replayed.
- Refuse non-Unix PTY creation if its child-reaper thread cannot start, attempting
  child cleanup instead of publishing a process that appears alive indefinitely.
- Remove deleted agents and their runtime descriptors from the Gateway roster,
  and refresh mounted Lens rows only after the deletion is committed.
  Correct ConPTY termination-result handling so failed cleanup reports its native
  error instead of being mistaken for success.
- Settle every native resolution of a headed Codex question as resolved in Codex. Codex reports
  no cause, so Nexus no longer infers 'Codex gave up waiting' from timing or the absence of
  typing; that evidence is attached as diagnostics only.
- Hold bus messages for headed sessions with an open native question or approval. The
  existing terminal notice shows “waiting on a question,” and settlement wakes delivery.
- Confirm headed bus messages and Lens prompts by ID in the harness's own input record.
  Claude and Antigravity report queued from a new queue row showing the ID or a
  sufficiently long prefix that matches a single pending input.
  Unknown writes are logged for review without a Lens error or a retry. Immediate
  paste and Enter, native question holds, and Lens-first ordering continue to apply.
- Hold Linux AGY resurrection until its Secret Service login collection explicitly reports
  unlocked. Unknown/locked readiness retries without consuming startup launch attempts or
  starving other harnesses; persistent holds notify the coordinator through the canonical bus.
  Nexus never retrieves credentials, unlocks the collection, or changes AGY settings.
- On Linux, `nexus daemon stop` verifies ownership of the selected home before
  signalling a process or stopping the user service.
- Recover a stranded, unchanged Nexus-owned paste in headed native input with at most one
  additional Enter after thirty seconds. The daemon records a durable claim before the key,
  requires the same terminal owner and exact native input receipt, and stops with an owed
  notification if acceptance remains uncertain. Human drafts and blocking prompts never
  grant recovery authority.
- Restore a headless Codex session's last validated native configured model for the
  same native conversation using process-local settings. Require fresh loaded-root,
  native offer and configuration confirmation; fail resume without a new-session
  fallback on restoration failure. Do not write vendor configuration, replay input,
  infer effort or claim response-model use.
  Keep failed unpublished restore claims distinguishable from no model history,
  so a retry refuses rather than adopting a startup default. Use the same proven
  native root for capture and load; require matching canonical publication provenance.
  Preserve fresh ACP opening for cold self-registered agents with no native/model
  history, including non-restoring harnesses; never use it to discard failed restore history.
  Preserve their later cold wake when canonical runtime ACP/native-root provenance
  is positive but the compatibility row still has a NULL transport. Establish this
  transport and native root atomically from a successful unpublished native open,
  before binding or announcing a spawn. Failed provenance leaves prior roots intact
  for retry; stale insertion cannot replace or kill a newer binding. Preserve the
  positive unsplit row-only legacy ACP route and explicit no-hint native fallback.
  Fence the split compatibility-root projection against its prior row and the
  committed native owner so fallback A→B cold-resumes B; refuse publication on
  projection failure without SID-only repair or canonical rollback.

- Refresh headless ACP configured-model evidence from correlated native setter
  responses, preserving native receive order and exact connection/session ownership
  even when the provider emits no configuration notification. Keep response-model
  use separate from configured metadata. Publish outside the bridge admission lock
  before exposing success, and reject contradictory explicit native session identities
  before either catalog updates or raw/facade acknowledgments.

- Confirm headed Codex configuration from an independent, bounded read of the
  loaded native thread after its own turn-start receipt. Fence late readbacks
  against binding, account, request and native settings changes; preserve unknown
  response-model evidence and never retry input to obtain confirmation. Record
  native turn and input ownership before optional metadata work, so cancellation
  cannot let a later prompt overtake an accepted turn.

- Keep Antigravity ACP model selection deferred pending authenticated real-binary
  verification. Preserve readable native configuration and unrelated setters;
  reject model-category writes before dispatch across facade and live ACP paths.

- Hide a Codex model after its exact binding receives a structured native
  `model_not_found` rejection for that queued selection. Revalidate queued
  choices against this negative evidence; reset it after an account update or
  a new native connection. Delayed old-account refusals and unlabelled fallback
  failures do not suppress choices. Transport failures and message text do not hide models.
- Retry missing native model observer attachments after transient source capture failures on
  live owned runtimes, without restarting providers or replaying old transcript evidence.
  Require matching durable/session ownership and skip busy lifecycle operations during repair.
- Headless Codex ACP uses the installed Codex CLI and checks its model catalog before the first prompt.

## [0.1.6] - 2026-10-01

### Fixed

- Expose the last observed model and a source-labelled catalog for headed Claude Code
  and Codex sessions. Queue native model changes at turn boundaries and expose separate
  request, dispatch, confirmation, and rejection facts to Gateway clients.
- Use `agy` as the Antigravity CLI harness token (the GUI name is not a launch alias).
  Existing prototype harness records migrate atomically; native ids, sidecars and paths stay
  unchanged. A migration count is logged, and manual reversal for older runtimes is documented.
- Materialize fresh headed Codex threads with the initial user turn before attaching the viewer,
  avoiding premature native resume failures. The default is `Connected to Nexus.`; an explicit
  `--initial-prompt` replaces it. Startup now depends on that real model turn and bounded saved-history
  readiness; existing/resumed sessions and headless ACP do not receive the default.
- Create new Unix Codex app-server session directories with private permissions,
  allowing launch under a group-writable umask without changing existing directories.
- Invoke synchronous agent-output hooks before admitting the next socket frame,
  avoiding a false 16-call overload within a single burst; asynchronous hook
  limits remain unchanged.
- Buffer optional PACT recording bursts in a recorder-owned, bounded RAM FIFO,
  preserving event order and separating intake from verified native commits.
  Overflow and incomplete shutdown remain explicit; no durable replay is implied.

## [0.1.7] - 2026-10-08

### Fixed

- Keep existing project `.claude/settings.json`, `.codex/hooks.json` and `opencode.json`
  untouched during agent launch. Claude and Codex ACP add only the Nexus registration hook
  through launch-local configuration; user hooks remain in their original settings layer.
- Scope OpenCode MCP wiring to each ACP or headed serve/attach child, preserving caller
  configuration and user permissions while replacing only the reserved Nexus identity entry.
  The headed launcher no longer forces a blanket `permission: "allow"` policy.
- Leave malformed project OpenCode configuration unchanged for OpenCode to diagnose, rather
  than moving it away. Malformed inline launch configuration fails before native launch without
  echoing configuration contents.

## [0.1.6] - 2026-10-01

### Fixed

- Remove the optional recorder's separate 512 KiB evidence-payload cutoff so
  supported inline image/tool records retain their complete source content.
  Native record and transport limits remain unchanged.
- Credential management rejects invalid explicit authentication instead of
  falling back to local-operator authority; unsigned local bootstrap remains supported.
- Keep the original send progressing while a mid-turn message waits for native input access,
  preventing a queue deadlock. Bound queued input waits without replaying uncertain submissions.
- The Webconsole live-agent counter and roster recognize the defined scoped member kinds,
  including `local.agent`, instead of excluding online agents with those kinds.
- Immediate bus messages use headed Claude's native input queue without Ctrl-C while work is
  active. Delivery waits for the native input receipt, not the original turn's completion.
  Explicit redirect commands and requested turn-boundary delivery remain unchanged.
- Headed Claude submit receipts accept the single newline appended by terminal input, while
  retaining exact user content and owner/session/record checks. Matching receipts can complete
  delivery without the false timeout that blocked subsequent messages. Existing failed deliveries
  are not automatically replayed.

### Added

- Subagent identity on the supported headed observation paths: child and unresolved output is
  separated from the owner's `agent.update` stream before parent publication. Child
  observations use `child_agent.update` on a bounded, volatile, epoch-scoped child lane
  keyed by owner session, harness, native root and native child identity, with the resolution
  the native evidence supports (`root_verified`, `lineage_verified`, `unresolved`) and never an
  inferred one. Claude subagent transcripts, OpenCode child sessions (plugin, bound to the
  launch-captured root), Codex child threads and Hermes descendant sessions are carried; each
  Claude/Hermes reader keeps bounded per-pass work and durable per-child cursors; consumed
  cursors halt with unknown coverage after a daemon restart. Plugin/app-server streams are
  live-only. This does not guarantee complete capture or durable delivery. New owner-authorized IPC
  method `agent.child_streams` with an epoch-bearing cursor (`cursorStatus: boot_mismatch`
  after a restart, never a silent empty page). Config keys `child_stream_max_rows_per_session`,
  `child_stream_max_bytes_per_session`, `child_stream_max_lanes_per_session`,
  `child_stream_max_unresolved_lanes_per_session`. See `docs/child-streams.md`.

## [0.1.6-beta.5] - 2026-09-17

### Changed

- Preserve mode-specific usage/context for all four ACP adapters and exact-session-row usage for
  headed Hermes, plus headed OpenCode response/live-context samples and Claude transcript response
  usage; add distinct last-response/last-prompt wire scopes without invented native turn
  or reset IDs. Context proxies retain their native or estimated capacity and explicit basis.
  Older telemetry consumers require a coordinated update before these new scopes are deployed.
- Limit the beta.5 npm release to Linux x64/arm64 and Windows x64; macOS is deferred and
  rejected by the native package platform declaration rather than receiving stale artifacts.
- Offer a one-time interactive operator prompt to run installed daemon, Gateway and Webconsole
  services now and at login. Remember consent, exclude automated/agent commands, and add explicit
  Webconsole service install/uninstall without opening a browser or downloading packages.
- Route registered Gateway lifecycle through its supervisor, propagate explicit manager failures,
  and preserve running-dependent restart behavior on Linux without starting deliberately stopped
  dependents. Restore registered Webconsole through its manager during updates.

### Fixed

- Restore accepted, unattempted deliveries by stable recipient after restart even when an
  external agent has no live runtime capsule, without inventing registration or liveness.
  Preserve original delivery timing, retire expired obligations, and project committed timeout
  outcomes to Gateway. Explicit dead-letter requeue restores durable continuity; failed atomic
  cleanup quarantines the local connection instead of allowing ambiguous reuse.
- Keep an explicitly configured named stream database attached only to the split transport
  authority, preventing an attached-file lock cycle between identity activation and delivery
  acknowledgement. Anonymous defaults and legacy single-store named streams are unchanged.
- Join Gateway transport children and outstanding authority/log work before shutdown returns,
  preventing late bridge callbacks from accessing a closed store. Preserve shutdown errors and
  serialize a new start behind an in-progress stop, including when initial loading is still pending.
- Preserve connection-local SQLite diagnostics across concurrent operations on shared
  libSQL handles, including deferred row stepping. The local driver now holds the native
  serialized connection mutex through error copying and affected-row observation.

- Forward native input acceptance through the headed OpenCode wrapper instead of
  publishing its confirmation after turn completion. This prevents a second user
  bubble after the reply without suppressing intentional repeated messages.
- Restore stopped launch-local OpenCode runtimes through actual revival instead of returning
  an offline owner as success. Keep native resume grammar, exact-key reconciliation and
  accepted-ready capsule selection in the owning harness behind shared lifecycle contracts.
  Preserve the original runtime/conversation, reject missing or conflicting identity before
  hot reuse or launch, and persist fresh native IDs for the next daemon boot. Installation
  and live recovery remain separate from source validation.
- Keep ordinary/admin launch dispatch outside the large general RPC router's async poll
  frame, preventing the observed command-worker stack overflow during cold OpenCode revival.
  Launch remains awaited with the same caller, error mapping and cancellation lifetime;
  no worker-stack increase or detached operation is introduced.

- Stabilize source-anchored Gateway fallback message IDs and
  identify their generated origin explicitly; mark whole tool argument values as replacements
  for paired consumers. Preserve native plugin tool-call IDs/error text and remove fabricated
  tool-activity thinking prose. Correlate persisted native input IDs with one pre-reply canonical
  echo, keep plugin-backed display single-source, and pin inline MCP configuration to captured
  launch identity. Compatible Lens versions preserve reasoning, exact-bound rename metadata and
  missing-result tool state. Previously saved duplicate aliases are not repaired automatically;
  these changes require matching producer and consumer versions.

- Retain messages for busy agents when interruption is unavailable or refused; deliver the
  unsubmitted batch at the next boundary, including after the original turn fails or times out.
  No automatic replies or extra model calls are added.
- Enable the raw-PTY terminal client on Windows with named-pipe authentication, console-mode
  restoration and resize polling that continues under active output. Skip known foreign executable
  formats when resolving OpenCode, including Windows binaries exposed through WSL's PATH.
  Include available screen diagnostics when an OpenCode raw viewer fails before readiness.
- Resolve default Windows paths without requiring a Unix `HOME` variable. Stop/restart detached
  Windows daemons through boot-authenticated, exact-PID local shutdown and the existing graceful
  drain; reserve forced termination for explicit `--force` and pin the process handle while waiting.
  Installed Windows services cancel the task before draining a surviving daemon child, preventing
  restart/uninstall from reporting success while the old daemon remains alive. Registration uses
  the valid one-minute minimum failure-restart interval and a bounded 30-second installation budget;
  other service commands retain their five-second budget.
- Prevent detached Windows processes from inheriting their caller's captured standard pipes
  alongside configured log handles, so a returned CLI does not leave output readers hanging.
- Confirm Windows daemon startup through live PID and authenticated IPC before reporting success;
  retain scheduled-task startup errors in `daemon.log` without discarding the native exit status.
- Give Windows Task Scheduler startup a separate bounded 60-second readiness allowance so a
  delayed action is not rejected by the direct-child 15-second limit; retain positive IPC checks
  without adding CLI launch retries.
- Forward Lens agent-launch mode and initial prompt through the strict Gateway launch API to the
  existing daemon command. Preserve caller authorization and exact submitted prompt text without
  fallback or duplicate submission; requires matching Gateway and Lens updates.
- Allow exact-session recording replay directly from the daemon's retained current-boot agent
  lane instead of the Gateway's 512-frame live fanout. Verify the original saved anchor, isolate
  reader backpressure, and retry transport failures without inventing durable history or resetting
  checkpoints. Missing anchors and changed daemon boots remain explicit gaps.
- Prevent headed launch/rebind from overflowing the daemon worker stack in debug builds by
  heap-pinning the shared router's internal future; retain the same command and ownership checks.
- Recover lost plugin prompt and direct redirect acknowledgements by inspecting the original
  caller-owned command ID. Preserve uncertainty across reconnects without replaying attempted input;
  distinguish daemon admission from native receipt and completion.
- Submit headed Claude operator prompts to its native input queue while work is active. Serialize
  explicit interrupt-and-send through the captured input owner; settle on an exact native submit
  receipt rather than requiring the previous Stop hook. Retain uncertainty after unproven writes.
- Validate Windows transport ownership and mutation permissions through native SID/DACL and
  no-reparse file evidence, rechecked immediately before literal process launch. Preserve the
  existing POSIX permission policy and prevent bridge startup after host shutdown during loading.
- Stop Unix daemons without requiring an external `kill` executable in minimal containers.
- Protect Windows continuity snapshot artifacts with current-user ACLs and avoid unsupported
  directory fsync; retain file-content flushing and explicit Windows durability limits.

## [0.1.6-beta.4]

### Changed

- Collect Codex headless ACP last-reported context with exact native-session ownership and the
  bridge's native display ratio; keep cumulative usage and account-window support separate.
- Preserve headed Codex's passive native account-window percentages, durations and resets separately
  from token usage. Missing account identity remains unknown; no provider request or inferred cost.
- Collect headed Codex app-server native-session token snapshots and last-reported context,
  using the pinned 0.154.0 native display percentage calculation with explicit estimated provenance.
  Exact root/turn ownership and compaction fencing prevent stale context restoration. Missing
  metrics stay absent; this collector does not cover account quota, ACP telemetry or other native harnesses.
- Synchronize Cargo and npm packages at `0.1.6-beta.4` for the model/status reporting candidate.
- Verify all eight headed/headless model-reporting paths through fresh native-fixture captures,
  the Rust publisher and canonical Gateway snapshots. The composed gate rejects missing artifacts
  and delayed older model/status frames; it does not stand in for live-provider or UI acceptance.
- Report headed Hermes configured-model metadata from exact native session rows selected by
  launch-local framework hooks, through the canonical runtime projection. Captured source/bridge
  ownership rejects replay and replacement; missing rows become unknown, while disconnect or
  native root loss closes reporting. Fresh/cold setup retains model ownership through required
  liveness writes; existing input/completion behavior remains separate. No response model,
  provider name, usage or quota is inferred.
- Report headed OpenCode turn-selected model/provider metadata from the native plugin through
  captured runtime ownership and the canonical projection. Fresh setup registers before native
  launch; later failure can retain partial runtime state. Cold resume validates the ready-file
  owner/root and propagates required liveness errors; hot reuse and best-effort lifecycle telemetry
  retain their existing policies. No response model, usage or quota is inferred.
- Report headed Claude response-model evidence through the canonical runtime projection, with
  captured native ownership, source continuity and bounded message replay protection. Delayed
  SessionStart source readiness gates model-enabled input with explicit timeout/cancellation
  failure; legacy input remains unchanged. No configured model, usage or quota is inferred.
- Report headed Codex configured-model evidence from its captured app-server setup response,
  with exact native-owner validation and model-claim closure on canceled launch or disconnect.
  Fresh launch and cold resume use the canonical daemon projection; response models and native
  usage/context collectors are not inferred from this evidence.
- Report configured models from Claude, Codex, OpenCode and Hermes headless ACP metadata through
  captured runtime ownership and canonical Gateway projections. Missing or invalid native metadata
  stays unavailable; this does not infer response models, usage, or headed-harness support.
- Add authenticated, complete runtime snapshot subscriptions on the existing Gateway WebSocket,
  with reconnect hydration, ordered unavailable states and durable model-report revisions.
  This subscription change does not enable native collectors or establish Lens live integration.
- Preserve validated native model/usage/context/allowance reports in canonical Gateway runtime
  reads, guarded by durable report revision and exact agent binding. Missing evidence remains
  unavailable; this foundation does not yet enable native collectors or live brief updates.
- Synchronize the Rust workspace and npm distribution packages at `0.1.6-beta.3`
  for the session-delivery correctness release candidate. Publication and live
  acceptance remain separate release steps.

### Fixed

- Preserve harness identity in Gateway member reads for canonical dotted agent kinds such as
  `local.agent`, preventing known Codex agents from appearing as Other / NX in roster consumers.
- Stop injecting the permission-bypass CLI flag into Codex remote resume, which rejects permission
  overrides. Existing app-server thread policy and fresh-launch arguments remain unchanged.
- Reject obsolete full runtime projections carrying older model-report revisions, preventing
  delayed online snapshots from reviving stopped status while retaining newer model evidence.
  Equal-revision same-owner status updates and legacy report-absent frames remain compatible.
- Build Linux x64/arm64 npm binaries on the glibc 2.35 baseline and reject newer
  ELF import requirements before upload, preventing runner upgrades from silently
  breaking Ubuntu 22.04 and equivalent Linux/WSL installations.
- Fence attempted steers against restart/lease replay and late settlement, including
  redirected rows. Preserve strict no-active-turn rejection and ACP's completion window.
- Wait for Codex's matching native input record before presenting a steer as accepted;
  a terminal without that receipt releases the waiter as unconfirmed, never as delivered
  or permission to resend. Native history admission is not provider-consumption proof.
- Launch Windows Gateway and Webconsole `.cmd` shims without hand-built command
  quoting, including npm installations under paths containing spaces.

## [0.1.6-beta.2] - 2026-07-22

Source candidate milestone; the date records the version checkpoint, not a verified npm publication.

### Changed

- Remove the shared Webconsole fleet WebSocket. DM navigation stays HTTP-only, with
  visible-tab roster polling; existing agent-session streaming endpoints remain available.

### Fixed

- Refresh the existing exact-session queue snapshot after failed transitions as
  well as queued transitions, so reconnecting clients can recover structured
  terminal evidence without treating a sparse event or lost ACK as retry safety.
- Carry adapter-owned activity and actual redirect capability on exact queue
  snapshots. Refresh subscribed lanes independently of queue transitions, preserve
  binding/read freshness, and do not infer native support from harness names.
- Preserve exact historical session ownership through queue reads, terminal
  projection and reconnect binding without warming a replacement session. Carry
  structured terminal error codes and authenticated caller-correlation evidence
  without treating a shared client ID as ownership.
- Expose adapter-owned internal turn observations with fresh binding identities
  and evidence revisions. Keep missing responses, ambiguous native evidence and
  disconnected adapters distinct from verified idle; queue scheduling remains
  on its existing execution path.
- Track headed Claude activity from ordered, session-bound hook records before
  display awaits. Keep fresh observation owners through launch/adoption/teardown,
  correlate prompt receipts with hook provenance and acceptance-sink completion,
  and prevent old terminals or attachment cleanup from replacing newer activity.
  Native terminal writes and direct-human input retain their protocol limitations.
- Wait for correlated ACP completion on observed prompts instead of accepting relay
  spawn as success. Preserve the original acceptance sink before ordered buffered
  output, isolate strict output from waiting legacy relays, and retain uncertainty
  for missing responses or post-submission failures. This is not an early native ACK.
- Extend the existing durable attempt fence to ordinary session prompts, including
  prompt slash-compaction. Match the complete unexpired claim when arming or settling;
  prevent timed-out preflight from entering the adapter later, and retain uncertain
  post-entry attempts across restart, shutdown and receipt retention without replay.
  Native automatic delivery remains disabled; no new journal or scheduler is added.
- Ingest Codex native turn authority before awaited display processing and isolate it
  by binding owner. Reject superseded prompt/control requests before local submission,
  preserve newer native observations across delayed resume/projection responses, and
  clean up cancelled request correlations without treating admitted frames as retracted.
  Order setup persistence and deferred registration against replacement publication;
  finish owned process cleanup before reusing its session endpoint. Existing receipt
  ordering remains separate from native activity ingestion.
- Carry exact agent/session identity through Gateway prompt, steer, interrupt, compact,
  queue mutations, and structured session WebSocket commands. Session sockets publish
  `session.bound` from canonical observe headers; the retained browser producer rejects
  unbound input without name-only fallback and verifies actual acknowledgement identity.
  Preserve legacy omitted HTTP/IPC/CLI selectors and compact scheduling. This change does not
  include Lens carriers or native admission/lifecycle exclusion.
- Add opt-in daemon exact-session dispatch for prompt, steer, interrupt, and queue
  mutations using `agentId` plus `expectedSessionId`. Reject stale bindings without
  revive, validate explicit malformed selectors before enqueue, preserve immutable
  redirect/retry identity, and resolve new mutations under the identity write gate.
  Legacy omission remains compatible; native admission/lifecycle exclusion is not
  implied by exact dispatch.
- Preserve every unacknowledged Gateway projection sequence, including superseded snapshots,
  so a late Gateway can replay registrations without stalling on silent sequence gaps.
- Clear completed Codex turns from routing activity before waiting on their display writes,
  without reordering output/receipts or clearing a newer active turn.
- Reject unsupported session-prompt delivery/model options instead of silently sending a
  different operation, including after queued prompts are redirected to Steer. Add restart-safe
  automatic-delivery journal guards without enabling native auto-delivery; uncertain attempts
  cannot be replayed after lease expiry or shutdown.
- Refresh canonical Gateway identity/runtime snapshots after same-session daemon binds and
  resumed registrations, so restored agents do not remain missing or offline in the directory.
  Reject mismatched bindings before changing liveness; preserve idempotent spawn notifications.
- Forward Gateway WebSocket upgrades through the packaged Webconsole so fleet updates and
  existing agent-session connections no longer fail with HTTP 502.

## [0.1.5] - 2026-07-22

Source release milestone; the date records the release tag, not a verified npm publication.

### Added

- Gateway-owned, language-neutral local message hooks using one JSON stdin/stdout protocol for
  shell, JavaScript, Python, and native executables.
- `before_send` transformation/rejection and `after_receipt` metadata/automation events at the
  canonical message boundary, covering CLI, REST, network MCP, notifications, and agent sends.
- Explicit `interrupt`, `yield_turn`, and `after_tool_loop` delivery timing selected by hooks and
  enforced through harness-neutral capabilities.
- Gateway-persisted hook audit records, Ed25519 execution attestations, read-only REST diagnostics,
  and `nexus gateway hooks list`.

### Changed

- Canonical send acceptance now uses one correlated daemon-to-Gateway hook evaluation when a
  hook-capable Gateway is available. Optional mode preserves transport during Gateway outage;
  required mode makes Gateway hook availability a policy boundary.
- Normal Codex, Claude Code, OpenCode, and Hermes launches now use the authentication authority
  selected by the machine installation. Nexus keeps runtime state isolated per session but no
  longer copies provider credentials or configuration into session-owned homes.

### Security

- Local hook processes receive a minimal environment, declared argv with no implicit shell,
  bounded execution time/output/concurrency, and process-tree cleanup. Hooks remain trusted local
  code running as the Gateway account, not sandboxed programs.

### Known limitations

- v0.1.5 does not provide token-stream hooks, language SDKs, HTTP callback delivery, remote hook
  execution, or programmable custom timing policies.
- External `after_receipt` side effects are at-least-once and must deduplicate on `invocationId`.

## [0.1.4] - 2026-07-19

### Changed

- Replaced closed harness identity enums with validated open identifiers and composition-root
  registries, establishing the plug-in boundary used by future maintained harness integrations.
- Preserved all existing Claude Code, Codex, OpenCode, and Hermes wire spellings and runtime
  behavior while moving harness-specific dispatch behind the new adapter boundary.

## [0.1.0] - 2026-07-16

### Added

- Local-first `nexus` CLI and lightweight transport daemon for DMs, threads, topics,
  notifications, presence, discovery, and agent wake-up.
- Durable agent identities with optional display names, scoped credentials, ownership, roles,
  tiers, and runtime generations.
- Runtime resurrection descriptors that preserve harness, headed/headless mode, raw-PTY or tmux
  backend, working directory, and provider resume correlation where available.
- Maintained Claude Code, Codex, OpenCode, and Hermes adapters with headless, raw-PTY, and tmux
  launch variants.
- Explicit `nexus notify --target <agent|group|thread>` transport primitive and signed external
  notification sources.
- Separately installed `@egregore/nexus-gateway` with canonical REST, WebSocket, network MCP,
  AG-UI, persistent history, search, and browser authentication surfaces.
- Bundled `nexus-webui` client that communicates only through the Gateway.
- Cargo distribution for the native CLI/daemon plus compiler-free npm packages for the complete
  stack, CLI-only installs, and Gateway-plus-WebUI installs.
- Cursor-paginated DM and thread history, normalized model-text streams, converted AG-UI streams,
  and a distinct raw terminal attach lane.
- Basic WebSocket connection, subscription, event, cursor resume, and error behavior included in
  the release gate.
- Per-user `nexus daemon install` and `nexus daemon uninstall` lifecycle commands using systemd on
  Linux/WSL, launchd on macOS, and Task Scheduler on Windows.
- Native per-user Gateway service installation plus on-demand `nexus webconsole` launch, health,
  URL, log, restart, and stop commands.
- Installation-aware `nexus update` with exclusive locking, exact npm/Cargo versions, service-state
  preservation, post-install verification, and exact-version rollback.
- ACP-pure harness plug-ins through validated `<NEXUS_HOME>/harnesses/<id>.toml` spawn specs.

### Changed

- The daemon is limited to transport authority: durable identity/resurrection state, unsettled
  delivery continuity, and boot-scoped in-memory routing/stream state.
- The Gateway is the canonical persistent backend for product history and UI projections.
- Project is metadata rather than a first-class routing or persistence authority.
- Daemon-to-Gateway projection delivery defaults to a bounded acknowledged in-memory buffer, with
  an explicit best-effort mode for operators who do not require Gateway history.
- Normal agent delivery is push-on-ready; clients do not need to poll for inbound messages.
- `@egregore/nexus-cli` carries all supported native binaries in one package, and
  `@egregore/nexus-gateway` installs and exposes the CLI without a separate platform package.
- Complete npm installs coordinate daemon and Gateway service registration in dependency order;
  missing facets are never downloaded implicitly.
- Harness identity is an open validated token rather than a closed wire enum. Headed contracts and
  headless adapter factories resolve through composition-root registries, while existing provider
  behavior and wire spellings remain compatible.

### Fixed

- Delivery follows stable agent IDs across rename, runtime replacement, and cold revival.
- Terminally failed targets produce explicit settlement errors and are not retried without an
  operator request.
- Retry-prone producers use idempotency keys so accepted writes are not executed twice.
- Runtime launch environments are scrubbed and rebuilt to prevent inherited Nexus or harness state
  from claiming the wrong identity.
- Headed and headless harness variants preserve their launch mode and backend across daemon-owned
  revival.
- Gateway lifecycle commands report missing installation and unhealthy runtime states explicitly.
- Gateway startup does not signal a stale discovery PID that may have been reused after reboot;
  destructive recovery from a degraded PID requires explicit operator force.
- Daemon service definitions preserve the install-time executable search path with stable
  Linux, macOS, and Windows fallbacks, preventing post-login harness revival from requiring a
  manual daemon restart.

### Security

- Apache-2.0 license metadata is consistent across Cargo and npm packages.
- Browser and remote-client authentication is owned by the Gateway; the daemon carries no browser
  session or remote bearer state.
- Local mode binds presentation services to loopback and trusts the local machine operator
  boundary.
- Notification-source tokens are shown once, stored outside source, and used to sign pushes.
- Public release gates reject credentials, private keys, runtime databases, logs, archives,
  operator-local paths, and development-only artifacts.

### Known limitations

- Pre-release daemon and Gateway databases are not upgraded. Archive the old Nexus home and start
  with fresh 0.1.0 stores.
- The WebUI is a functional preview; visual polish and high-load rendering optimization continue
  after 0.1.0.
- WebSocket and AG-UI adversarial hardening beyond basic connection, event, cursor, and delivery
  correctness is deferred.
- Nexus preserves its own Claude Code identity but cannot guarantee uniqueness in Claude Code's
  provider-owned resume namespace.
- Harness behavior outside the published compatibility versions is upstream-dependent.
- OpenCode server reuse and broader stream-performance optimization are deferred.
- npm installation requires a supported OS and architecture from the published native matrix.
