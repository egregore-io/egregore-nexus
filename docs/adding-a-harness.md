# Adding a harness

Nexus identifies every agent runtime with an open-set
[`nexus_contracts::HarnessId`]. A harness ID is a lowercase ASCII token matching
`^[a-z][a-z0-9_-]{0,63}$`; it is not a closed enum. Adding an ID therefore does not require a
wire-contract or generated-TypeScript change.

The built-in adapters are `claude`, `codex`, `opencode`, `hermes`, and `agy`. Integrate new providers
through the registries below instead of adding a new `match` ladder across the daemon.

## Architecture

Harness behavior has two separate registries:

```text
HarnessId
   |
   +-- contract registry -- headed program, launch policy, resume, slash commands
   |
   `-- adapter registry --- headless session, inject, stream, cancel, process lifecycle
```

The contract registry lives at the `egregore-nexus` composition root because it may depend on all
in-tree harness crates. The adapter registry lives in `nexus-agent` and maps a `HarnessId` to a
factory. Both registries are keyed by the validated string token.

An unknown but valid ID is accepted by the contract layer and resolves to a generic non-headed
contract. Launch still fails clearly unless an adapter factory was registered for that ID. There is
no implicit provider fallback and no normalization to a built-in ID.

`Harness::revive_readiness` provides a read-only, asynchronous prerequisite check before
resurrecting a stopped runtime. The default is ready. Harnesses may return a bounded,
credential-free hold code; the daemon bounds the probe, releases its lifecycle/concurrency
leases while waiting, and rechecks runtime identity and operator revocation before retrying.
The route-specific planner owns identity and bound-native-key checks. Probe readiness in each
cold branch before constructing a launch plan: observer claims, reporting revisions and sidecar
work must remain untouched while held. Return a typed hold; never use a generic liveness
shortcut in front of the planner. A separate per-agent spawn gate must cover unpublished
open and publication across all revive entry points; it must not block operator stop.
A readiness hold is separate from a failed launch. A proven bound live path terminates before
the probe. Unbound tmux adoption also waits for readiness: an adoptable pane must not authorize
a later cold-launch branch if it disappears. This does not change explicit fresh-launch
authentication behavior.

There are two integration paths:

1. **Spawn-spec manifest** for an ACP-pure, headless runtime. This is the runtime plug-in surface and
   requires no Nexus rebuild.
2. **Harness crate** for a provider that needs headed launch, native resume, bootstrap, a structured
   bridge, or other provider-owned behavior. Rust harness crates are linked at build time; v0.1.4
   does not define a dynamic Rust ABI.

## Path 1: ACP spawn-spec manifest

Use a manifest when the complete integration is “start this command and speak ACP over stdio.”
Create `<NEXUS_HOME>/harnesses/<id>.toml`; the file stem is the harness ID.

```toml
[command]
program = "goose"
args = ["acp"]
cwd = "/opt/goose"                # optional; launch cwd is used when omitted
env = { GOOSE_MODE = "acp" }      # optional
```

Only `command.program` is required. Unknown fields and an empty program are rejected. At daemon
startup, manifests are read in deterministic ID order and installed into both registries:

- the contract side is a generic **non-headed** contract;
- the adapter side uses the shared `AcpEngine` with the manifest command.

The command belongs only to the ACP adapter. It is deliberately not advertised as a TUI program,
so `nexus launch --tui <id>` fails closed. Launch it explicitly in headless mode:

```bash
nexus launch --headless --name goose-worker goose
```

Manifest environment entries are applied first. Nexus then applies its per-runtime identity
environment so a manifest cannot replace `NEXUS_AGENT_ID`, `NEXUS_CLIENT_KEY`, or the other
daemon-issued launch values.

Invalid or unreadable manifests are logged and skipped independently. A missing manifest directory
means no external harnesses. A runtime that needs hook installation, provider configuration,
permission flags, or native session discovery has outgrown a manifest and should use a harness
crate.

Relevant files:

| Purpose | Path |
|---|---|
| Manifest parser and composition-root installation | `core/crates/nexus/src/spawn_spec.rs` |
| Generic ACP adapter | `core/crates/nexus-agent/src/adapter/spawn_spec.rs` |
| Manifest parser regressions | `core/crates/nexus/tests/spawn_spec.rs` |
| Adapter command regressions | `core/crates/nexus-agent/tests/spawn_spec.rs` |

## Path 2: code-owned harness crate

Use a crate under `core/crates/harness/<name>/` when the integration has provider-specific
behavior. Keep that behavior inside the crate and expose it through shared contracts.

### 1. Implement the headed contract

Implement `nexus_harness_core::Harness`. The most important methods are:

| Method | Responsibility |
|---|---|
| `program` | Native headed executable, or `""` when the harness has no headed mode |
| `agent_token` | Stable harness ID stored in runtime identity; normally override this explicitly |
| `headed_runtime_kind` | Existing generic screen path or an in-tree structured bridge |
| `resolve_tail` | Preserve provider-native argv or lift documented sidecar resume metadata |
| `headed_cli_command` / `headed_pty_command` | Build the headed command without invoking it |
| `launch_spec` | Resolve cwd isolation and provider-specific extra argv |
| `resume_style` | Exact native resume-key handling, or unsupported |
| `translate_slash_command` | Opt in only to native commands the provider actually supports |

The default tail contract is verbatim pass-through. Do not add friendly Nexus aliases for native
provider flags. The default slash-command contract is fail-fast unsupported.

Return an empty `program()` for an ACP-only harness. A non-empty program makes headed launch and
attach eligible, so it must name an executable that can actually run interactively on the current
platform.

### 2. Implement the headless adapter

Implement `nexus_agent::Adapter`, normally over the shared `AcpEngine`. The adapter owns:

- process creation and cleanup;
- ACP initialize and session create/load;
- complete-prompt injection;
- completion receipts and timeout classification;
- update translation;
- interrupt/steer behavior;
- provider session correlation;
- harness-specific bootstrap and configuration isolation.

`LaunchCtx` supplies the working directory and daemon-issued identity environment. Do not inherit
ambient `NEXUS_*`, provider-home, or another runtime's writable configuration.

Probe the provider's ACP MCP capabilities before injecting a stdio MCP server. Set
`LaunchCtx::suppress_acp_mcp` when the provider does not accept it, and use the `nexus` CLI on the
runtime `PATH` as the harness-neutral bus path.

### 3. Register both halves at the composition root

Export a function like this from the harness crate:

```rust
pub fn register(registry: &mut nexus_agent::AdapterRegistry) {
    registry.register(
        &nexus_contracts::HarnessId::new("acme").expect("valid built-in id"),
        std::sync::Arc::new(|ctx| {
            std::sync::Arc::new(AcmeAdapter::new(ctx)) as std::sync::Arc<dyn nexus_agent::Adapter>
        }),
    );
}
```

Then wire the contract and adapter at the two explicit composition-root sites:

| File | Change |
|---|---|
| `core/crates/nexus/src/harness_registry.rs` | Add the contract to `builtin_contracts()` |
| `core/crates/nexus/src/daemon/app.rs` | Call the harness crate's `register()` while building the adapter registry |

Do not add the ID to a contract enum; none exists. Do not hand-edit
`gateway/src/shared/types/contracts.gen.ts`.

## Runtime and identity invariants

The generic identity graph stays provider-neutral:

- `agents` owns the durable agent ID, mutable display name, role, tier, and metadata;
- runtime rows own launch mode, harness ID, backend, cwd, process ledger, and lifecycle state;
- messages, memberships, subscriptions, and grants resolve to stable agent IDs;
- project remains metadata, not a routing or authorization authority.

Harness-specific resume and bridge state belongs to the harness crate or its sidecar repository, not
in shared identity tables. Provider resume IDs are correlation keys, not Nexus identity.

On revive, preserve the original launch shape:

1. resolve the stable agent and runtime descriptor;
2. select the original headless/headed mode and terminal backend;
3. reuse an exact native resume key only when the provider supports it;
4. wait for the provider bridge to become ready;
5. inject the unsettled delivery once;
6. settle only after the adapter's completion/receipt signal.

Never substitute “continue latest” for a missing exact resume key.

## Message and activity boundaries

Every harness uses the same high-level lanes:

```text
message delivery -> harness-safe injection -> normalized agent.update events
                                      |
                                      `-> raw PTY/tmux attach bytes (headed only)
```

Raw terminal bytes are ephemeral attach data, not canonical model text. Prefer a structured native
bridge when the provider exposes one. The generic PTY reader is only a fallback for providers that
do not expose structured activity.

At minimum, normalized activity should cover:

- accepted user input, once;
- assistant text;
- reasoning when exposed;
- tool-call start/update/end;
- usage or provider metadata when exposed;
- turn completion and terminal failure.

Do not emit cumulative text snapshots as separate completed messages. Do not turn terminal redraws
into accepted user input.

Tool events must conform to [C-TOOL v1](tool-call-contract.md): `tool` is the machine tool name and
`input` is the structured argument object. Use `nexus_contracts::ToolCallData` where possible.

## Capabilities

Report only behavior the live adapter can perform. Relevant capabilities include:

- headless prompt injection;
- headed attach;
- native resume;
- native steer;
- interrupt-and-send;
- structured tool events;
- raw terminal streaming.

Presence alone is not an input capability. If a terminal runtime masks input or is inside a tool
loop, expose that runtime state instead of asking the frontend to infer it.

## Required verification

Keep tests outside production source files. Add focused coverage for:

- harness-ID validation and serialization;
- registry lookup and unknown-ID failure behavior;
- command, argv, cwd, and environment construction;
- ACP create/load/inject/cancel;
- accepted-input deduplication and completion receipts;
- update translation and C-TOOL fields;
- process cleanup and exact resume correlation;
- raw PTY and tmux startup when headed mode is supported.

Add integration coverage for:

- launch and registration;
- five direct-message turns;
- a shared-thread turn;
- offline wake in the original launch shape;
- active-traffic daemon restart;
- Gateway normalized-text and AG-UI views;
- terminal attach for every supported headed backend;
- zero unexplained dead-letter rows.

Run the repository gates:

```bash
scripts/check core-test-layout
scripts/check release-identity
scripts/check architecture
scripts/check boundaries
scripts/check rust-workspace
pnpm --dir gateway typecheck
pnpm --dir gateway test
pnpm --dir gateway build
pnpm --dir gateway check:contracts
```

Live provider and resurrection testing belongs in the resource-bounded disposable Docker validator.
Never point it at an operator's live Nexus home.

## File reference

| Purpose | Path |
|---|---|
| Open harness identifier | `core/crates/nexus-contracts/src/harness.rs` |
| Shared headed contract | `core/crates/harness/core/src/lib.rs` |
| Headless adapter registry | `core/crates/nexus-agent/src/registry.rs` |
| Contract registry | `core/crates/nexus/src/harness_registry.rs` |
| Launch routing | `core/crates/nexus/src/daemon/app/launch_orchestration.rs` |
| Headed supervisor | `core/crates/nexus/src/daemon/pty_supervisor.rs` |
| Shared ACP engine | `core/crates/nexus-agent/src/adapter/engine.rs` |
| PTY text fallback | `core/crates/nexus-pty/src/screen_text.rs` |
| Gateway stream fidelity gate | `gateway/src/server/agui/streamFidelity.test.ts` |

## Built-in status

| Harness | Headless | Headed | Structured headed activity |
|---|---|---|---|
| Claude Code | yes | raw PTY or tmux | native hook/transcript forwarder |
| Codex | yes | app-server-backed TUI | app-server notifications |
| OpenCode | yes | native plugin + raw PTY or tmux viewer | native plugin events |
| Hermes | yes | gateway bridge with a tmux viewer | gateway bridge events |
| Antigravity CLI (`agy`) | yes (`agy acp`) | raw PTY or tmux (`agy --mode auto`) | native hook/transcript forwarder |

This table describes the adapters shipped with Nexus. It does not make the identifier set closed.

## agy token compatibility

`agy` is the canonical Nexus token for the Antigravity CLI. `antigravity` names the GUI
and is not a launch alias. Update old launch commands and user configuration explicitly.
The native program is still `agy` (`agy.exe` on Windows).
The upgrade does not rewrite already-running clients' environments or generated launch
configuration. Regenerate those with `agy` before re-registering against the new runtime;
the generic registration/storage API is not a legacy-token normalization layer.

When a managed `agy acp` launch has the Nexus MCP bridge and an explicit workspace,
Nexus offers its bundled instructions at `.agents/skills/nexus-bus/SKILL.md`. It
does not overwrite an existing regular skill, traverse linked skill directories,
or install headed hooks. Set `NEXUS_SKIP_AGENT_SKILL_INSTALL=1` (or
`NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL=1`) to opt out of the installation. ACP permission
requests continue through the existing daemon decision broker and operator UI.

On opening a supported store, exact prototype `antigravity` harness values are changed to
`agy` in typed agent, runtime, resurrection, launch and native-binding fields in one transaction.
A binding-key collision refuses the upgrade and rolls it all back; no binding is merged or
deleted. A nonzero upgrade logs `rows_migrated` after commit (or writes the count to stderr
when INFO logging is disabled, never both). Vendor source ids, native ids,
metadata, recorded output, paths, environment variables and `antigravity_runtime_state` remain
unchanged. Reopening is idempotent; no schema version or published migration SQL is rewritten.

Older prototype runtimes do not understand `agy` records. Before reverting to one, back up the
database and stop its writer using your normal operator procedure. In a SQLite client that
stops on its first error, run the applicable block below. On any error, issue `ROLLBACK`;
do not delete a conflicting binding to force the downgrade. These statements reverse *all*
canonical `agy` rows, including newly created ones. Running a newer runtime migrates them
forward again. Nexus never performs this reversal automatically.

For a full compatibility database (not a split identity database):

```sql
BEGIN IMMEDIATE;
UPDATE sessions SET agent = 'antigravity' WHERE agent = 'agy';
UPDATE agents SET default_harness = 'antigravity' WHERE default_harness = 'agy';
UPDATE agent_runtimes SET harness = 'antigravity' WHERE harness = 'agy';
UPDATE initial_prompt_deliveries SET harness = 'antigravity' WHERE harness = 'agy';
UPDATE transcript_archive SET harness = 'antigravity' WHERE harness = 'agy';
UPDATE native_thread_bindings SET provider = 'antigravity'
  WHERE provider = 'agy' AND kind = 'harness';
COMMIT;
```

For the daemon's durable split identity database:

```sql
BEGIN IMMEDIATE;
UPDATE agents SET default_harness = 'antigravity' WHERE default_harness = 'agy';
UPDATE agent_runtimes SET harness = 'antigravity' WHERE harness = 'agy';
UPDATE identity_sessions SET harness = 'antigravity' WHERE harness = 'agy';
UPDATE initial_prompt_deliveries SET harness = 'antigravity' WHERE harness = 'agy';
UPDATE native_thread_bindings SET provider = 'antigravity'
  WHERE provider = 'agy' AND kind = 'harness';
COMMIT;
```

The split transport store is boot-scoped, not another durable identity file. If manually
reversing a retained transport database, its only applicable statement is
`UPDATE sessions SET agent = 'antigravity' WHERE agent = 'agy';` inside a transaction.
Do not run blocks for tables absent from that database.

## agy headed hook envelope boundary

Headed Antigravity (`agy`) writes native hook events through its per-runtime `hook.sh` observer
into `hooks.jsonl`:

- **Fast path (`<= 256 KiB`):** Pure POSIX shell logs the hook payload verbatim with zero helper
  overhead.
- **Supported oversized compaction (`> 256 KiB` up to `16 MiB`):** Compacted outside `flock` using
  `python3` (streaming) or `node` (`node` is present on every supported npm install; no other
  runtime prerequisite is required). Compaction preserves attribution and lifecycle fields, emits a
  bounded full-content SHA-256 prompt witness (`lastUserInputSha256` and `lastUserInputLen`) for
  exact turn-receipt and transcript correlation, preserves failure presence (`error` and
  `toolCall.error`) independently of excerpt length, and enforces a hard `< 3800`-byte single-line
  ASCII ceiling.
- **Outside the supported boundary:**
  - If neither `python3` nor `node` is available on `PATH`, the Tier 3 POSIX fallback does not
    scrape stdin JSON (avoiding false identity or completion fabrication from nested fields).
    Instead it emits only the authoritative argv `event` plus explicit markers `"truncated": true`,
    `"degraded": true`, `"degradedReason": "no_helper"`, and `"identityUnavailable": true`, and
    exits `0` so `agy` is never blocked.
  - If a single hook payload exceeds the `16 MiB` capture ceiling, the record is marked with
    `"inputCapped": true`, `"degraded": true`, and `"degradedReason": "capture_ceiling_exceeded"`,
    preserving fields salvaged before the cutoff and exiting `0`.

[`nexus_contracts::HarnessId`]: ../core/crates/nexus-contracts/src/harness.rs
