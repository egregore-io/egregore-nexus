# Nexus coding standards


> Generated from `egregore-docs/nexus/technical/style-guide/` — change it there, not here.


[← Nexus docs](README.md)


## Principles

Where does something belong? Ask in this order.

1. **Does every client need it?** Then it belongs into Nexus: identity, routing, waking, agents, jobs, hooks. Nexus knows nothing of Lens: no tickets, no projects as an authority, no screens.
2. **Is it about one harness?** Then into its crate under `core/crates/harness/`, behind the traits of `nexus-harness-core`. Never a special case in the daemon, the CLI or the Gateway.
3. **Can it be switched off without Nexus breaking?** Then it is a plugin.
4. **Does it come from outside this computer?** Then it is the Gateway. On this computer clients use the local socket.

### Rules

- **Mechanism below, rules above.** The proxy and the bridge pass on, stop or change what they are told to. Why, is decided by the one who uses them.
- **Events, no polling.** Whoever knows a change tells it. A timer is only right for something that is itself about time, like a job or a deadline.
- **One way for one thing.** Headed and headless, Claude and Codex take the same path. A second path for one case is a fault waiting.
- **General, not made for one case.** If a name of a customer, screen or agent appears in a condition, the solution is too narrow.
- **Every system.** Linux, Windows and macOS can do the same. Where a system lacks something, build the way; do not refuse.
- **Identity is proven.** Who calls comes from Nexus, never from a name in the request. Treat an agent name only as an ingress alias; resolve it once to the immutable `agent_id`, then use that ID for authorization, routing, attribution, runtime lookup, delivery, and revival.
- **Preserve identity across restarts.** Agent identity stays stable across runtime replacement, rename, and revival.
- **Projects are metadata.** Identity, routing, and authorization never depend on a project table or project lifecycle.
- **Separate streams.** Keep raw terminal bytes, normalized model text, and AG-UI presentation as separate streams; raw terminal bytes are never canonical history.
- **Distinct delivery rules.** DMs, threads, topics, and notifications share transport primitives but keep their own delivery and visibility rules.
- **Hooks belong to Nexus.** The daemon notifies plugins that declare a hook in their manifest; operator hook files stay in the Gateway, called over a typed correlated port. Plugin hooks must not delay what they report.
- **Acknowledgement is a state transition**, not a log message.
- **Bounded.** Every queue, retry, read and wait has a limit, and says so when it is reached.

### Decided, not yet built

- Durable product history moves out of a separate Gateway model to daemon/PACT recording. Today, Gateway `gateway_*` tables already live inside `nexus.db` and are accessed through `plugin.db.*`.
- The Gateway serves only what comes from outside. On this computer, clients use the local socket directly instead of going only through the Gateway.
- Nexus always runs as a service of the system, on every platform.

### Change it safely

1. **Rules not to break:**
   - Keep concrete harness names out of core production sources outside `core/crates/harness/*`; `scripts/nexus-boundary-gate.allow` only shrinks.
2. **Other places that change along:**
   - Lower a file's count in `scripts/nexus-boundary-gate.allow` whenever you remove a harness-name reference from it.
3. **Tests that prove it:**
   - Run `scripts/check architecture` and `scripts/check boundaries`.

## When to touch the core

The core is `core/crates/nexus`, `nexus-store`, `nexus-contracts`, `nexus-dispatch` and `nexus-bus`. Every agent on every computer depends on it, an error there stops all of them. So the rule is: **not, unless nothing else works.**

```mermaid
flowchart TD
  A["I need something new"] --> B{"About one harness?"}
  B -- yes --> H["Its crate in harness/"]
  B -- no --> C{"Can a plugin do it with\nwhat exists today?"}
  C -- yes --> P["A plugin"]
  C -- no --> D{"Would other plugins\nneed the same door?"}
  D -- yes --> E["A general extension point or hook\nin the core, then a plugin that uses it"]
  D -- no --> F["Talk about it first"]
```

### Good reasons

- A fault in the core itself.
- A door that is missing for every plugin: a hook, an extension point, an event.
- Something all harnesses share and each does on its own today.

### Bad reasons

- One client, screen or customer needs it.
- It would be quicker there.
- The plugin would have to be changed too.

### Change it safely

- Only the door goes into the core, what happens behind it stays in the plugin.
- Contracts only grow: new fields may be missing, old ones keep their meaning. An older Lens has to go on working.
- One change to the core is one branch, without anything else in it.
- Say in the review which of the good reasons it is.
- Run `scripts/check architecture`, `scripts/check boundaries`, `scripts/check rust-workspace` and the update test from Data if a table is touched.

## What to build on

Before you write something new, look whether its place is already there. Nexus has no classes to inherit from: you implement a trait, or you use what the trait gives.

| You want to | Implement or use | In |
| --- | --- | --- |
| Support another harness (headed) | `Harness`, `HarnessInput` | `core/crates/harness/core/src/lib.rs`, `core/crates/nexus-pty/src/lib.rs` |
| Support another harness (headless ACP) | `AcpSessionPort` (normally over shared `AcpEngine`) | `core/crates/nexus-contracts/src/acp_ports.rs` |
| Send something to an agent or thread | `DispatchPort`, `BusPort` | `core/crates/nexus-contracts/src/ports.rs` |
| Find out who somebody is | `IdentityPort` | `core/crates/nexus-contracts/src/ports.rs` |
| Hand events on | `EventSink` | `core/crates/nexus-contracts/src/ports.rs` |
| Add an ability from outside | A plugin with an extension point | Plugins |

### Key `Harness` methods

- `program`: native headed executable, or `""` for an ACP-only harness.
- `agent_token`: stable harness ID stored in runtime identity.
- `headed_runtime_kind`: generic screen path or in-tree structured bridge.
- `resolve_tail`: verbatim provider-native argv or documented sidecar resume metadata (no invented Nexus aliases for native flags).
- `headed_cli_command` / `headed_pty_command`: build the headed command without running it.
- `launch_spec`, `resume_style`, `translate_slash_command`: isolation, exact native resume keys, and opt-in native slash commands only.

### Registering a new harness

Wire both halves at the explicit composition-root sites (no contract enum exists):

- `core/crates/nexus/src/harness_registry.rs`: add the contract to `builtin_contracts()`.
- `core/crates/nexus/src/daemon/app.rs`: call the crate's `register()` while building the adapter registry.

Do not inherit ambient `NEXUS_*`, provider-home, or another runtime's writable configuration; probe ACP MCP capabilities and set `LaunchCtx::suppress_acp_mcp` when unsupported.

### Revive invariants

- Preserve the original headless/headed launch shape and terminal backend (`mux`, with `pty` alias; `tmux` is no longer supported).
- Reuse an exact native resume key only when supported. Never substitute "continue latest" for a missing exact resume key.
- Harness-specific resume and bridge state stays in the harness crate or sidecar, not in shared identity tables.

### Rules

- **Take the defaults.** `Harness` answers most questions itself. Override only what is different for yours, and write in the crate why.
- **Fail closed.** What your harness cannot do says so with its default or a typed error. It does not pretend.
- **A new trait needs two users,** or one user and a test that stands in for the other. For one user a function is enough.
- **Do not copy to change a little.** Give the shared one what it lacks, or leave it.
- **Depend on the contract, not on the crate that fulfils it.** `nexus-contracts` knows nobody; everybody may know it.

## Names

A name says what the thing does, to somebody who does not know the story behind it.

| Do | Do not |
| --- | --- |
| `gateway_upgrade_refreshes_digest` | `t1836_fix`, `slice3_gateway` |
| `retry_after`, `read_deadline_ms` | `tmp`, `data2`, `handleStuff` |
| roles in tests: `sender`, `peer`, `operator` | names of people or agents |
| `known_bundled_digests.json` | `digests_v2_final.json` |

- No ticket numbers, steps, names, dates or versions in files, functions, types, tests, variables.
- Tickets belong into branches (`fix/t1836-gateway-refresh`), commits and pull requests.
- A test name is a sentence about behaviour: `a_slow_read_does_not_refuse_the_start`.
- A unit stands in the name: `_ms`, `_bytes`.
- The same thing has the same name in Rust, TypeScript, the database and on the wire.

## Functions and types

The first word of a function says what it costs and whether it can fail. Take the word from this list; do not add a second one for the same thing.

| Word | Means | Example |
| --- | --- | --- |
| `is_`, `has_`, `can_`, `should_` | A question, gives yes or no, changes nothing | `is_valid_plugin_id` (`core/crates/nexus/src/cli/plugin_registry.rs`) |
| `parse_` | Text into a type, fails on bad input | `parse_requested_resume_key` (`core/crates/harness/antigravity/src/headed.rs`) |
| `validate_` | Checks, gives nothing back but an error | `validate_relative_path` (`core/crates/nexus/src/cli/plugin_registry.rs`) |
| `verify_` | Checks a proof: signature, digest, identity | `verify_agy_screen_detector_version` (`core/crates/harness/antigravity/src/native/approval.rs`) |
| `resolve_` | Finds the one thing behind a name or path | `resolve_tail` (`core/crates/harness/antigravity/src/lib.rs`) |
| `read_` | From a file or the database, may be missing | `read_json_records_bounded` (`core/crates/harness/antigravity/src/native/forwarder.rs`) |
| `list_` | Several, always with a limit | `list_missing_claude_session_id` (`core/crates/harness/claude/src/storage.rs`) |
| `ensure_` | Makes it so if it is not yet, can run twice | `ensure_column_if_missing` (`core/crates/nexus-store/src/daemon_store.rs`) |
| `record_` | Writes down that something happened | `record_retired_root` (`core/crates/harness/antigravity/src/storage.rs`) |
| `publish_`, `emit_` | Tells others, does not wait for them | `publish_tool_call` (`core/crates/harness/antigravity/src/native/forwarder.rs`), `emit_structured_log` (`core/crates/nexus-common/src/log.rs`) |
| `spawn_` | Starts a task or process of its own, and somebody owns its end | `spawn_codex_forwarder` (`core/crates/harness/codex/src/app_server/forwarder.rs`) |
| `handle_` | Answers one kind of request at the edge. Not for anything inside | `handle_connection` (`core/crates/harness/codex/src/app_server/transport.rs`) |

- `get_` only for something that is already there in memory. For a file or the database it is `read_`.
- A function that changes something and gives something back says the change: `take_idle_connection`, not `idle_connection`.
- No `and` in a name: `save_and_notify` is two functions.
- More than about four parameters: give them a type with names.
- `true` and `false` as a parameter: use an enum, the call has to be readable.

### Types

| Ending | For |
| --- | --- |
| `...Port` | What a layer needs from another one (`DispatchPort`, `IdentityPort`, `BusPort`) |
| `...Sink` | Takes events (`EventSink`) |
| `...Backend` | One of several ways to do the same thing (`SecretBackend`) |
| `...Error` | Typed errors of one boundary |

Not: `Manager`, `Helper`, `Util`, `Common` for something new. They say nothing, and everything ends up in them.

## Plugins

How a plugin is named, bounded, and cut. How to write one step by step: Writing a plugin.

### Names

| What | Form | Example |
| --- | --- | --- |
| `id` | Short, small letters, digits, and dashes | `pact-recorder` |
| Repository | `nexus-<id>` | `nexus-pact-recorder` |
| `package` | `@<scope>/nexus-<id>` | `@egregore/nexus-pact-recorder` |
| `binary` | `bin/nexus-<id>` | `bin/nexus-pact-recorder` |
| Tables, `storage.prefix` | `<id with underscores>_` | `gateway_`, `lens_` |
| `provides[].rpc` | What is done, with dots | `tools.call` |
| Command | `nexus <id> <verb>` | `nexus accounts list` |

The `id` never changes: folders, tables and permissions hang on it. The `displayName` may.

### Exact validation rules

- **Plugin `id` (`is_valid_plugin_id` -> `is_valid_external_subcommand_name` in `core/crates/nexus/src/cli/external_subcommand.rs`):**
  - Strictly matches `^[a-z0-9][a-z0-9-]{0,31}$` (1 to 32 bytes, starts with lowercase ASCII letter or digit, remaining bytes lowercase ASCII letter, digit, or `-`).
  - Must not collide with built-in subcommands (`is_builtin_subcommand`: `daemon`, `mux-host`, `help`, or any Clap subcommand or alias).
- **Manifest paths (`validate_relative_path` in `core/crates/nexus/src/cli/plugin_registry.rs`):**
  - Must be clean relative paths with no leading `/`, no `\`, and only normal path components.
- **SHA-256 digests (`is_valid_sha256_hex`):** exactly 64 ASCII hex characters.
- **Storage prefix (`validate_table_prefix_for_tier` in `core/crates/nexus-store/src/plugin_db.rs`):**
  - Strictly matches `^[a-z][a-z0-9_]{1,23}_$` (3 to 25 bytes, starts with lowercase ASCII letter, ends with `_`, only `[a-z0-9_]`).
  - Must not start with or be a prefix of any entry in `RESERVED_PLUGIN_PREFIXES` (`sqlite_`, `idx_`, `trg_`, `vw_`, `tmp_`, `temp_`, `nexus_`, `core_`, `bus_`, `command_`, `session_`, `sessions_`, `agent_`, `agents_`, `identity_`, `routing_`, `delivery_`, `remote_`, `account_`, `initial_`, `native_`, `producer_`, `retired_`, `schema_`, `inbox_`, `live_`, `developer_`, `settled_`, `stream_`, `thread_`, `threads_`, `topic_`, `topics_`, `subscription_`, `subscriptions_`, `message_`, `messages_`, `reply_`, `transcript_`, `notification_`, `notifications_`, `project_`, `projects_`, `source_`, `sources_`, `in_flight_`, `daemon_`). Note that `account_` and `identity_` are blocked while plural first-party prefixes `accounts_` and `identities_` stay allowed.
  - Non-`Privileged` plugins may not overlap `PRIVILEGED_ONLY_PREFIXES` (`gateway_`).
  - Must not match `<core_table>_` (via `is_core_protected_table`) or be a prefix of any table in `PERSISTENT_CONTINUITY_TABLES`, `VOLATILE_TRANSPORT_TABLES`, or `GATEWAY_ONLY_PRODUCT_TABLES`.

### How it is cut

- **One plugin, one job.** If its summary needs "and", think about two.
- **A process of its own.** It talks to Nexus only through the daemon: extension points, hooks, `plugin.db.*`. It never opens `nexus.db`.
- **The manifest says everything it does:** points, hooks, tables, what it needs. What is not in there, it may not do.
- **Tier `standard`.** `privileged` only for what serves Nexus itself, with a reason in the review.
- **It can be missing.** Nexus and other plugins work without it. `dependencies` are optional wherever that is possible.
- **Quick answers.** A worker handles one call at a time. What takes long goes into a task of its own.
- **`failMode: closed`** only where going on without it would be unsafe, like credentials. Everything else is open: the plugin fails, Nexus goes on.

### Data

- Every table is in the manifest, with how long its rows are kept.
- Another plugin's tables are not read. Ask it, or listen to a hook.
- Raise `version` with every change of the tables, else the update does not run (Data).

### Rules for extenders

- **Subscribe, do not poll.** Use the events lane and observe sockets.
- **Handle `input.err`.** Sends are correlated by `clientMessageId`; a rejection is a frame, not an exception.
- **HMAC everything inbound.** Sources reject unsigned payloads; extenders should too.
- **Never impersonate.** One identity per controller; act on other agents only through permitted surfaces (DMs, granted `Admin` tier, or legitimate operator credentials).
- **Policy state goes in metadata**, not in side files invisible to the fleet.
- **Make receipt side effects idempotent.** `after_receipt` is at-least-once; use its stable `invocationId` as the dedupe key.

### Rules inside and outside

Nexus gives the mechanism, the plugin holds the rules: which account, which model, who may do what. A client like Lens only shows what the plugin says, and decides nothing on its own.

## Rust

- `cargo fmt --all`. No own formatting.
- Small crates with explicit traits. No import across layers because it is quicker.
- Public shapes live in `core/crates/nexus-contracts`. Change them there, then generate the TypeScript mirror.
- Production files hold no tests: no `#[cfg(test)]`, no `mod tests`. Tests stand in `tests/` of the crate (`scripts/check core-test-layout`).
- **Errors:** typed at every public boundary. Tell what failed and what helps, never pass on the bare text of a database or provider. No `unwrap()` on anything that comes from outside.
- **Never swallow an error.** `let _ =` on a result needs a comment that says why it does not matter (`scripts/check silent-failures`).
- **Waiting:** a notification or a channel, not a loop with `sleep`. Every wait has an end.
- **Deadlines** fit slow computers. Do not count opening a file on a busy disk as a failure.
- Comments say why, not what. If a comment explains what a line does, rename something.
- A new dependency needs a reason, and a licence `core/deny.toml` allows.

## TypeScript

For the Gateway and the JavaScript SDK.

- Strict types. No `any` at a boundary; what comes in is checked, then typed.
- `gateway/src/shared/types/contracts.gen.ts` is generated: run `pnpm --dir gateway gen:contracts` and verify with `pnpm --dir gateway check:contracts`. Never edit it by hand; commit the Rust change, generated TypeScript, and golden fixtures together.
- Server and browser code do not import each other. UI modules consume HTTP or WebSocket contracts only.
- The Gateway reaches the database through the daemon (`plugin.db.*`), never by opening `nexus.db`.
- In a transaction read first, then write. A read after a write that is not committed yet does not work through the adapter.
- Matching an error by its text is a last resort. If it must be, allow for what a database adds: `no such column: g.chosen_at` is the same as `no such column: chosen_at`.
- Keep WebSocket events cursor-addressable and idempotent at presentation boundaries.
- A new event for hooks is a new adapter. Registry, engine, audit and signing are used, not copied.
- Keep hook programs language-neutral: one `nexus.hooks/v1` JSON input, one JSON output, logs on stderr, and no shell interpolation unless the manifest explicitly invokes a shell.
- Never expose token deltas or raw agent-session streams through message hooks.
- Production code has no switch for a mock. Tests pass in stores and clocks.

## Data

You have changed a table, and an installed Nexus updates without losing anything or refusing to start.

1. Add, do not change: a new column that may be empty. An older Nexus must still be able to read the row, because people go back.
2. Write the migration so that it can run twice.
3. For a table of the Gateway (`gateway_*`): add the column to `ADDITIVE_GATEWAY_COLUMN_MIGRATIONS`, raise `CURRENT_GATEWAY_SCHEMA_VERSION`, and raise the version in `gateway/nexus-plugin.json.template`. Without the last one the migration does not run on an update.
4. Test the update from the last released version, with a home that was really used: started twice, an agent has answered, closed.
5. Count agents, messages and accounts before and after.

**What can go wrong:** a fresh install always has the new column and proves nothing about an update.

More: Migrations

## Tests

A test exists to catch a fault that could really happen. Fewer tests that do that are worth more than many that only repeat the code.

### Rules

- **First the test that fails, then the repair.** It is the smallest one that shows the reported fault.
- **Test behaviour, not the inside.** If a test breaks when nothing changed for the operator, it is the wrong test.
- **No `sleep` as a hope.** Wait for the thing itself, with a limit.
- **Never against a live home.** `NEXUS_HOME` points to a temporary folder, the port is not `4100`.
- **Stand-ins come from real recordings,** and say from which version.
- **Real agents** only in a container or a virtual machine.
- **Release-oriented scripts** implement a side-effect-free `--help` without invoking Docker, Cargo, Nexus, package managers, browsers, or runtime mutation.
- **Hook retry tests** assert one accepted message and one logical invocation, and cover both deterministic adapter/runner boundaries and the canonical-source practical gate.
- **A flaky test is a fault,** in the test or in the code. Find out which; do not run it again until it is green.
- **Green for this commit.** A result from another commit proves nothing about this one.

### Which ones to run

While you work: the ones of the part you touch. Before review: that, plus the gates.

```bash
scripts/check core-test-layout
scripts/check release-identity
scripts/check architecture
scripts/check boundaries
scripts/check rust-workspace
scripts/check silent-failures
pnpm --dir gateway typecheck
pnpm --dir gateway test
pnpm --dir gateway build
pnpm --dir gateway check:contracts
```

What to run on each kind of change: Test

## Changes and review

You have one change that somebody else can understand, check and take back.

### Steps

1. One concern per change. A second idea gets its own branch from the latest `main` (`main` stays releasable; never push directly to `main`).
2. Name the branch by ticket and content: `fix/t1836-gateway-refresh`.
3. Repair the cause. If you only treat the symptom, say so.
4. Leave out what nobody asked for: no reformatting, no "while I am here".
5. Write an imperative commit subject saying what is different now ("Refresh the Gateway when its folder changes"), and put why in the body. Do not add `Co-Authored-By`, tool, model, or session attribution trailers.
6. Run the checks in Tests and update docs/changelog for behavior or operator-visible changes.
7. For the review, write: what was wrong, what changes, how you proved it, and what you did not test.
8. Approved pull requests are squash-merged, then the branch is deleted. Releases use annotated tags `vX.Y.Z` (or `vX.Y.Z-beta.N`).

### What the reviewer looks for, in this order

1. Can it lose data, stop Nexus from starting, or let somebody in?
2. Is it in the right place (Principles)?
3. Does the test fail without the change?
4. Is there a shorter way?

Style alone never holds a change. A hold names the place, the case that breaks it, and the way out.
