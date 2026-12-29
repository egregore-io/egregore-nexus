# Distribution

[← Nexus docs](README.md)

This source tree targets Nexus 0.3.0 (see `VERSION`); the npm registry carries whichever release was
last published, so check it for what is installable today. Nexus has three runtime facets and three
public npm entry packages plus five platform implementation packages, and npm packages, native binaries, and release evidence share one canonical
version. The Cargo crates are not published to crates.io today; the CLI and daemon are distributed
through npm or built from source.

## Artifact map

| Facet | Package | Command | Responsibility |
|---|---|---|---|
| Complete install | npm `@egregore/nexus` | `nexus`, `nexus-gateway`, `nexus-webui` | Installs the standard Nexus packages |
| CLI and daemon | npm `@egregore/nexus-cli` | `nexus` | Identity, routing, wake, runtime lifecycle, delivery settlement |
| Gateway + WebUI | npm `@egregore/nexus-gateway` | `nexus`, `nexus-gateway`, `nexus-webui` | CLI/daemon plus REST, WebSocket, MCP, AG-UI, history, search, edge auth, browser UI |

The npm CLI never compiles Rust or downloads binaries from an install script. Its small facade
uses exact-version optional dependencies, and npm selects the package for the current OS and CPU:

| Platform | Native implementation package |
|---|---|
| Linux / WSL x64, glibc | `@egregore/nexus-cli-linux-x64-gnu` |
| Linux / WSL arm64, glibc | `@egregore/nexus-cli-linux-arm64-gnu` |
| macOS Intel | `@egregore/nexus-cli-darwin-x64` |
| macOS Apple Silicon | `@egregore/nexus-cli-darwin-arm64` |
| Windows x64 | `@egregore/nexus-cli-win32-x64-msvc` |

Each implementation contains the Nexus executable, its matched `acp/` tree, `share/` runtime subsystems (`nexus-proxy`, `nexus-accounts` and `pact-memory-mcp` when bundled), and
`integrity.json` with the exact version, target, binary SHA-256 and ACP inventory
SHA-256. The launcher verifies both against the installed files. A missing,
mismatched or damaged optional package produces a reinstall error; it does not run a different
Cargo installation. An explicit `NEXUS_NATIVE_BIN` remains available for intentional overrides.
Do not omit optional dependencies when installing a prebuilt release.

Postinstall atomically materializes the selected verified executable at the historical
`@egregore/nexus-cli/native/<target>/nexus` path (`nexus.exe` on Windows). This preserves the
canonical native pathname captured by the 0.2.3 updater and existing service definitions. It
replaces the directory entry without truncating the inode an existing daemon may still use.
It uses a hard link where possible and an exclusive copy on a different filesystem. The
compatibility copy and adjacent adapters are materialized together. A failed binary
replacement restores the previous adapters. Neither is in the facade tarball. A fresh
`--ignore-scripts` install can execute the selected optional package directly.

Native release builds use ThinLTO, one codegen unit and optimization level 3, with symbol
stripping. Unwinding remains enabled for the runtime's existing recovery boundaries. Native
artifact size and install/update behavior must be qualified on each supported platform.

Linux x64 and arm64 prebuilt binaries require glibc 2.35 or newer, including WSL's
Linux distribution. Release builds pin Ubuntu 22.04 runners for both architectures,
execute the packaged launcher on that baseline, and inspect ELF imported symbol
versions before upload to reject requirements above glibc 2.35. This check is not
provider-runtime validation. Older glibc and musl distributions are outside this
prebuilt baseline; use a compatible distribution or build from source.

## Gateway runtime dependencies

The headless HTTP handlers live in server modules shared with the WebUI route adapters. The
published headless bundle does not import those UI adapters, React or React Router. Runtime
JavaScript dependencies are bundled into `dist-gateway/headless.mjs`; the SQLite worker has its
own `dist-gateway/sqlite-worker.mjs` bundle because it runs on a separate thread. The package
retains the built WebUI assets and command launchers.

Only the CLI facade and the matching optional libsql native binding remain npm runtime
dependencies. The five exact-version libsql optional packages match the supported targets above;
the Linux packages use GNU libc. The upstream libsql JavaScript wrapper is bundled, so installing
its unused musl/native alternatives is unnecessary. Build-time and UI libraries remain development
dependencies for source development. Harness binaries, including Claude Code, are installed
separately.

## Installation

```bash
npm install --global @egregore/nexus          # everything
npm install --global @egregore/nexus-cli      # CLI + daemon only
npm install --global @egregore/nexus-gateway
```

The Gateway package installs and exposes the CLI and carries the built WebUI. No public WebUI-only
package is published. Native implementation packages are installed through the facade. All packages must install without a source checkout.

### macOS installation

Install `@egregore/nexus` on Apple Silicon or Intel. Check the published version and the
corresponding workflow results before installing.

The native workflow builds and tests `darwin-arm64` on `macos-15` and `darwin-x64` on
`macos-15-intel`. It verifies the final ad-hoc signature and saves each binary as a standalone
archive with SHA-256 checksums. Each binary ships in its matching platform npm package.
Candidate jobs install the matching native package and the three public entry packages in a clean prefix, run the installed
CLI, install the daemon LaunchAgent, and restart it through `nexus daemon start`. The
jobs health-check the loopback Gateway and deliver a DM and reply through a scripted
`other` client. Cleanup stops the Gateway and removes the LaunchAgent. Provider
sessions, automatic startup after login, and GUI notarization require separate qualification.

Publication orders the five platform packages before the facade, then the Gateway and umbrella.
All eight packages share one exact release version, with per-tarball SHA-256 and npm SRI evidence.
Run the candidate checks first, publish the exact tarballs under a
non-latest tag, and run clean registry checks on both Macs for the exact version. After
promoting all eight packages, run the registry checks again for `latest`. The separate
`npm-macos-install-smoke` workflow records native architecture, package versions and integrities,
binary SHA-256, and runtime results.

## Lifecycle

```bash
nexus daemon install     # register for login, restart on failure, and start now
nexus daemon status

nexus gateway install     # register Gateway after ensuring the daemon service
nexus gateway start       # starts the daemon first when needed
nexus gateway status
nexus gateway logs
nexus gateway restart
nexus gateway stop
nexus gateway uninstall

nexus webconsole launch
nexus webconsole status
```

Daemon installation is per-user: a systemd user unit on Linux and WSL, a LaunchAgent on macOS,
and a limited-privilege Scheduled Task on Windows. `nexus daemon uninstall` stops the supervised
daemon and removes its native registration. Installation reports success only after the daemon PID
is live and stable; otherwise it exits nonzero with log and native service-manager guidance.
`nexus daemon start` remains available for a one-off detached run.

When the installed npm topology already contains the Gateway, `nexus daemon install` also installs
the Gateway service after daemon health succeeds. It never downloads a missing facet.

`nexus gateway install` ensures the daemon service and registers an independently supervised
Gateway with dependency ordering and restart-on-failure. `nexus gateway start` never installs
software. If the Gateway executable is missing, it returns a precise error naming
`@egregore/nexus-gateway`. Registered Gateway start/stop/restart commands use its native service
manager; they do not fall back to a detached process when the manager fails.

On Linux, an atomic `nexus daemon restart` also restarts its running Gateway and Webconsole
dependents; `nexus gateway restart` restarts a running Webconsole without restarting the daemon.
Explicitly stopped dependents stay stopped. This uses systemd `PartOf` restart propagation, not
reverse start dependencies: a separate stop followed by start leaves stopped dependents stopped.
This restart-chain guarantee is Linux-specific, not a macOS/Windows login or recovery guarantee.

The first interactive operator invocation offers one remembered prompt to run every installed
component now and at login. It never downloads missing packages or opens a browser. Scripts,
agent sessions, help/version, JSON/quiet and CI invocations skip this prompt.

Webconsole can be registered as a login service with `nexus webconsole install`, or through that
first-run prompt. Explicit installation requires a healthy Gateway service and captures its URL
and the current PATH. `nexus webconsole uninstall` removes this registration; Gateway/daemon
uninstall removes the dependent Webconsole service first. Without registration it remains on demand.
`nexus webconsole launch` starts or reuses it,
waits for daemon and Gateway health, and opens the browser. `--no-open` is available for remote and
headless hosts. Non-loopback binding is explicit and emits a security warning.

The Gateway writes discovery under the Nexus home after it binds. Clients should use
`nexus gateway status` rather than assuming port 4100, because the default resolver may select an
available port from 4100–4110. An explicit `NEXUS_GATEWAY_PORT` disables fallback.

## Updates

```bash
nexus update --check
nexus update
```

Automatic update is available only to a managed npm or Cargo installation. The npm launcher marks
whether the active installation is CLI-only, Gateway, or complete; the updater changes only those
facets. A Cargo-managed binary (one under `CARGO_HOME/bin`, defaulting to `$HOME/.cargo/bin`, with `cargo` on
`PATH`) is updated through `cargo install
egregore-nexus` from crates.io and covers only the native CLI and daemon; that path cannot succeed
until the crate is published. Manual and development binaries print the
package-manager recovery path instead of guessing ownership.

Normal `npm install --global @egregore/nexus` and `nexus update` retain the same entry points
across the 0.2.3-to-0.2.4 packaging change. Upgrade qualification must exercise the old updater
and installed services; a fresh-install command smoke alone does not prove this compatibility.

Updates use an exclusive lock, exact versions, bounded command output, service-state snapshots,
post-install command and health verification, and exact-version rollback. Daemon, Gateway, and
Webconsole are restored in dependency order only when they were running before the update. An
operator can inspect the structured receipt under the Nexus home after completion.

## Platform matrix

| Platform | Native CLI/daemon | Gateway/WebUI | Headed harness note |
|---|---:|---:|---|
| Linux x64 | Release baseline | Release baseline | raw PTY and tmux; live twelve-variant gates run here |
| Linux arm64 | Release baseline | Release baseline | native build, tests, packaging, and command smoke; provider binaries remain external |
| Windows x64 | Release baseline | Release baseline | named-pipe IPC/projection/attach, Task Scheduler lifecycle, native package and Gateway gates |
| WSL | Release baseline | Release baseline | Linux package plus stable-identity and systemd handoff gates |
| macOS x64 | Release baseline | Loopback startup and health | Provider and GUI checks are separate |
| macOS arm64 | Release baseline | Loopback startup and health | Provider and GUI checks are separate |

Harness executables are external prerequisites. See [headless ACP compatibility](cli.md#headless-acp-compatibility).

### Sealing a desktop runtime

Stage the executable at `bin/nexus` in a new release directory. Run
`node scripts/nexus-runtime-acp.mjs --runtime /absolute/runtime` before sealing
the installer. This builds standalone bridges from the locked dependencies in
`scripts/acp/` and prints one digest binding the executable to the adapter inventory.
Include the entire `acp/` directory in the release checksums. In installer verify
and preflight, pass the same runtime path and `--verify <digest>` to that script;
verification is offline and refuses missing, extra or changed files.
Rollback selects the previous release directory, verified against its own digest.
Keep the original verifier for releases predating the adapter bundle. Never copy
a new bridge over the previous runtime.

On a disposable validator with test-account CLIs and no adapters on PATH, run
`python3 scripts/t1294-bundled-acp.py --runtime /absolute/runtime` to check the
deployed Claude and Codex processes and their completed replies. This is separate
from the offline fixture and packaging checks.

Linux contributors can reproduce the native Windows source gate with the disposable fixture in
[Windows validation](windows-validation.md). The canonical public workflow runs the Windows build,
tests, named-pipe transport handshake, Gateway reconnect test, packaging, and launcher smoke on a
native Windows runner.

## Package requirements

Every published package must:

- report the version in `VERSION` (`0.3.0` for this source tree) and license `Apache-2.0`;
- contain no source-checkout or operator-local path dependency;
- contain no credentials, OAuth state, runtime database, logs, screenshots, or captured model
  output;
- install in a clean home without invoking a compiler;
- expose successful, side-effect-free `--help` and `--version` behavior where applicable;
- ship with checksums, an SBOM, provenance metadata, and a documented rollback or yank action.

The Rust workspace pins exact internal runtime dependency versions; its crates are not published
to crates.io. npm packages are packed and installed from their tarballs in
isolated directories before publication.

## Release gate

The macOS release checklist uses the candidate and clean-registry workflows above. See
[Release regression and rollback](release-regression.md#macos-release-checklist).

The minimum artifact gate is:

```bash
scripts/nexus-three-facet-package-smoke
```

It packages and installs the native CLI/daemon, Gateway, WebUI, and npm CLI launcher into clean
temporary homes, starts the services, checks Gateway and WebUI health, and validates package
identity. The complete release also requires deterministic code gates, the twelve-variant
active-traffic resurrection gate, and the twelve-variant three-hour endurance gate on the exact
source revision.

## Pre-release reset and post-publication recovery

Before installing a release over a development build with an unsupported pre-release schema:

1. stop the old Gateway and daemon;
2. archive the old Nexus home, including database WAL/SHM files when present;
3. start the release with a fresh Nexus home;
4. retain the archive until the new installation passes smoke checks.

After publication, recovery uses package-manager-native controls: deprecate affected npm
versions and publish a corrective version. Only a prior public version may
be restored to an npm dist-tag. The annotated release tag is never moved.

Use the exact withdrawal commands and versioned artifact-evidence procedure in
[Release recovery](release-recovery.md).

## Optional PACT recorder

Standard packages omit the recorder. The draft [official plugin list](../plugins/official.json) records the expected source revision. A null revision means the entry has no build pin yet. Repository and package names identify intended destinations and do not imply publication.

Use a clean local `egregore-lens` checkout at the listed commit and a sibling `pactree` checkout alongside it as required by `nexus-pact-recorder/plugins/pact-recorder/Cargo.toml`. From the Nexus root, build into a fresh directory. Run plugin installation as the operator against the intended Nexus home.

```sh
node scripts/recorder-package.mjs ../egregore-lens ./out/pact-recorder
nexus plugins add ./out/pact-recorder
nexus plugins status pact-recorder
```

The build checks the source pin, builds the locked native binary and records its SHA-256 in the plugin manifest. The installed plugin belongs to the Nexus home. Replacing the desktop runtime leaves that registration in place. Verify an enabled installation with the release gate's `--recording-binary` option pointing at the installed executable.

For source integration tests set `PACT_RECORDER_ROOT` to the recorder checkout. The platform packer's `--recording-worker DIR` separately opts into the Python worker sources from a pinned checkout. It does not install the native plugin. The default and `--no-recording-worker` both omit those sources.
