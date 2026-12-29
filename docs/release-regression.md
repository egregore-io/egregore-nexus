# Release regression and rollback

[← Nexus docs](README.md) · [Distribution](distribution.md)

Release evidence is valid only for the exact source commit and packed artifacts being published.
A source change after a gate starts invalidates later evidence.

## Source gates

Run the structural and identity gates first:

```bash
scripts/check release-identity
scripts/check core-test-layout
scripts/check architecture
scripts/test-nexus-release-entrypoint-help
```

Then run the Rust and Gateway gates in a resource-bounded disposable environment:

```bash
scripts/check rust-workspace
scripts/check rust
scripts/check acceptance
scripts/check gateway
pnpm --dir gateway build
```

The public hygiene gate rejects private plans, operator paths, internal personas, secret-like state,
assistant workflow artifacts, and attribution trailers from the public tree.

## Resumed registration projections

Before release, run `cargo test -p egregore-nexus --test registration_projection` from `core/`
and the Gateway `src/server/projection/apply.test.ts` suite. The producer regression uses
split-authority temporary stores, the real registration paths and projection sink, and a late
Gateway protocol connection. It covers stopped/missing runtimes, missing compatibility agent IDs,
invalid identity rejection before liveness/publication, and replay of the final online snapshot.
The Gateway suite separately verifies snapshot application into missing/stopped descriptors.

These are composed automated projection checks, not evidence of an instant rendered-client update
or a live provider restart. Do not auto-start Gateway, fabricate client presence, or edit the
operator's databases to pass them. Coordinate any installed-daemon restart and live rendered-client
or provider verification separately after source review.

## v0.1.5 host-isolation evidence

Freeze the live host runtime before an isolated validation run, then compare it afterward:

```bash
scripts/nexus-v015-host-isolation-snapshot snapshot > host-before.json
# Run the disposable validator without mounting the host Nexus home.
scripts/nexus-v015-host-isolation-snapshot snapshot > host-after.json
scripts/nexus-v015-host-isolation-snapshot compare host-before.json host-after.json
```

The snapshots contain only daemon boot/PID/executable identity, Gateway and Webconsole listener
ownership, and daemon IPC path/inode metadata. Comparison ignores `capturedAt` and fails on any
other drift. The script never reads or hashes Nexus or Gateway databases, WALs, or logs; tests use
`--home` and `--proc-root` fixture seams instead of the live host runtime.

## Webconsole lifecycle validation

Validate the packed CLI lifecycle before browser checks, using a disposable home, stores, ports,
and process tree isolated from installed services. Never attach to, restart, or signal host Nexus
processes for this validation. Retain commands, exit statuses, bounded logs, and health/discovery
observations tied to the exact candidate and packed artifacts.

Required checks cover every `nexus webconsole` subcommand and its release parameters:

- install and uninstall, including registration and removal of the isolated per-user service;
- launch, including browser opening and `--no-open` behavior;
- start and status, including repeat-start idempotency;
- URL output;
- logs, including bounded log following;
- adoption after discovery metadata is missing;
- restart, verifying replacement of the intended process and renewed health;
- graceful stop and forced stop, verifying process and listener shutdown;
- final healthy recovery after those lifecycle transitions.

These are validation requirements, not a promise of a bundled acceptance runner or a claim that
they have passed. CLI lifecycle evidence does not substitute for rendered-browser behavior,
human-attribution, authentication, or WebSocket validation.

## Fresh-schema gates

v0.1.0 supports fresh stores only. The release gate must prove:

- a fresh daemon identity/continuity store creates the complete baseline;
- the daemon transport store is boot-scoped and in memory;
- reopening the identity store is idempotent;
- a fresh Gateway store creates the complete product-history baseline;
- reopening the Gateway store is idempotent;
- unsupported pre-release schema versions fail closed;
- no package silently upgrades a pre-release database.

## macOS release checklist

- Pass native build and lifecycle tests on both `macos-15` (Apple Silicon) and
  `macos-15-intel` (Intel) for the release commit.
- Verify each standalone archive's SHA-256 and confirm the extracted executable has
  the expected Mach-O architecture and a valid ad-hoc signature.
- Confirm the single npm CLI tarball contains both Darwin executables. Retain a passing
  clean-prefix smoke receipt on each Mac runner for the same three npm tarballs. It
  covers `nexus --version`, LaunchAgent install and restart, loopback Gateway health,
  a model-free DM and reply, and LaunchAgent removal.
- After staging the npm tarballs on a non-latest tag, run the exact-version registry
  workflow on both Macs. Repeat with the bare umbrella install after promoting `latest`.

## Packed-artifact smoke

Validate what users install, not only the checkout:

- Cargo-pack and install the CLI/daemon graph from a clean directory;
- pack `@egregore/nexus` and the single multi-platform `@egregore/nexus-cli` tarball;
- pack and start `@egregore/nexus-gateway` plus its bundled WebUI without the source checkout;
- read the expected release version from the candidate's root `VERSION` file and verify
  `nexus --version` reports exactly `nexus <VERSION>`; record the source revision separately in
  the immutable candidate manifest;
- exercise `gateway start|status|logs|restart|stop`;
- confirm a missing Gateway installation returns `GATEWAY_NOT_INSTALLED` and an install command.

Use `scripts/nexus-v01-release-validation` for the deterministic command ledger.

## Twelve-variant harness gate

The practical matrix covers every supported harness in three launch shapes:

| Harness | Headless | Headed raw PTY | Headed tmux |
|---|---:|---:|---:|
| Claude Code | required | required | required |
| Codex | required | required | required |
| OpenCode | required | required | required |
| Hermes | required | required | required |

Each participant must complete a five-turn direct-message exchange, one shared-thread exchange, and
a notification delivery with timestamps. Evidence includes logs and headed screenshots.

## Active-traffic resurrection gate

Run the resurrection fixture separately from the endurance soak:

```bash
scripts/nexus-v010-resurrection-run <candidate>
scripts/nexus-v010-resurrection-gate <candidate>
```

The daemon is restarted while thread traffic and unsettled delivery exist. Passing requires:

- all twelve stable Nexus identities remain bound correctly;
- each variant revives in its original headless/headed shape and backend;
- native resume correlation remains correct where the harness exposes it;
- messages accepted before or during restart settle exactly once;
- all participants demonstrate post-restart thread context;
- Gateway reconnects and resumes projections without fabricating settlement;
- zero unexplained dead-letter rows.

Provider identity caveats must be reported separately from Nexus identity failures.

## Three-hour endurance gate

Only after resurrection passes, run the exact candidate for 180 minutes:

```bash
scripts/nexus-v010-endurance-gate <candidate> 10800
```

The soak uses the same twelve variants in one thread. It records checkpoints, delivery state,
participant activity, resource use, Gateway/WebSocket observations, logs, and screenshots.

Required checkpoint cadence is:

- 5 minutes for the first early warning;
- three 10-minute intervals followed by one 15-minute interval;
- five 20-minute intervals;
- one final 30-minute interval.

Silence at a checkpoint requires diagnosis before an activity injection. Browser screenshot failure
is presentation evidence and does not automatically fail transport, but it must be recorded. A
delivery failure, unexplained participant loss, identity mismatch, or dead-letter row fails the run.

Only one endurance container may run at a time. Bound its CPU, memory, and process count so the host
remains usable.

## Peer relay update

When a release changes the Gateway peer-relay protocol, storage schema, or plugin contract, update
the deployed peer relay as part of the release before qualifying linked computers across versions:

1. **Audit (read-only):** Record the running image digest, container/compose path, volume path,
   public auth-error header behavior, signing-key hash, and durable row **counts only** (never
   export user or member names). Confirm the candidate schema preserves existing members, enrolled
   nodes, sessions, and signing identity.
2. **Build with plugin manifest and path:** Ensure the packaged Gateway bundle includes
   `nexus-plugin.json.template` and the container sets `NEXUS_GATEWAY_PACKAGE_DIR` to the packaged
   Gateway directory. Without both, plugin auto-registration fails and the Gateway stays in
   `migrating` without opening the relay or SNI listener.
3. **Isolated smoke tests (zero downtime):** Before stopping the live relay, run two
   `--network none` containers against the candidate image:
   - Fresh empty state: verify `/api/v1/health` returns `"status":"ok"` (not `migrating`), the SNI
     listener opens, and `GET /api/v1/peer/relay` with `x-nexus-relay-auth: node-v1`,
     `x-nexus-relay-role: listen`, and a valid `x-nexus-relay-slot` returns `401` with
     `X-Nexus-Relay-Auth-Error`.
   - Synthetic legacy `gateway.db` matching the live table schemas: verify durable rows migrate
     into `nexus.db` `gateway_*` tables intact while the legacy file remains untouched for
     rollback.
4. **Stop, seal backup, and cut over:** Keep the previous image cached. Stop the relay, copy the
   compose file and state volume into a staging backup directory, generate `MANIFEST.sha256`
   excluding `MANIFEST.sha256` itself, verify the checksums, atomically rename into place, swap
   the image tag, and start the new container.
5. **Post-cutover verification:** Wait for `healthy`. Confirm:
   - `nexus --version` matches the target release;
   - migrated durable row counts match the pre-cutover counts (counts only);
   - the node signing-key SHA-256 is unchanged;
   - the public `node-v1` WebSocket upgrade returns `401` with `X-Nexus-Relay-Auth-Error`;
   - live linking succeeds across all supported client versions (e.g., current and prior desktop
     and daemon releases).
6. **Rollback:** If health fails, any durable count drops, identity changes, or live linking fails
   within 15 minutes, stop the container, restore the sealed backup volume and compose file, start
   the cached previous image, and wait for `healthy`.

## Release decision

Publish only when the exact candidate has:

- clean source, schema, and packed-artifact gates;
- a passing twelve-variant active-traffic resurrection run;
- a complete passing 180-minute endurance run;
- reviewed logs and screenshots;
- no unresolved release-blocking dead-letter rows;
- a public history free of private records and correct Apache-2.0 metadata.

## Rollback

List saved binaries and restore one by hash:

```bash
scripts/nexus-rollback
scripts/nexus-rollback <sha>
```

After rollback, perform one coordinated daemon restart and repeat daemon health, Gateway health, a
DM, a thread post, and a live-session observation. A rollback changes the running binary; it does
not make a newer store schema compatible with an older release.
