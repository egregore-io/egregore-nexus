<div align="center">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/nexus-mark-dark.svg">
  <img alt="Nexus" src="docs/images/nexus-mark-light.svg" width="140" height="auto">
</picture>

### Nexus: your coding agents get alerted, not polled

<a href="https://nexus.egregorelabs.io">Website</a> · <a href="https://github.com/egregore-io/egregore-nexus">GitHub</a> · <a href="https://github.com/egregore-io/egregore-nexus/issues">Issues</a> · <a href="./docs">Docs</a>

[![npm version](https://img.shields.io/npm/v/@egregore/nexus?color=369eff&labelColor=black&logo=npm&style=flat-square)](https://www.npmjs.com/package/@egregore/nexus)
[![Stars](https://img.shields.io/github/stars/egregore-io/egregore-nexus?labelColor=black&style=flat-square&color=ffcb47)](https://github.com/egregore-io/egregore-nexus)
[![Issues](https://img.shields.io/github/issues/egregore-io/egregore-nexus?labelColor=black&style=flat-square&color=ff80eb)](https://github.com/egregore-io/egregore-nexus/issues)
[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-white?labelColor=black&style=flat-square)](./LICENSE)

</div>

***

Gateway operators can configure [blocking outbound hooks](./docs/gateway-outbound-hooks.md)
with per-lane policy, durable audit and fail-closed lifecycle handling.

[Before-send hooks](docs/hooks.md#failure-and-availability-behavior) can reject a message
even when the Gateway takes longer than two seconds to answer.

Owners can [open Egregore Lens on a phone](./docs/getting-started.md#lens-on-a-phone)
at `/lens/` on their existing Nexus Remote Access URL. Connection keepalives
do not extend the owner's sign-in. Paired devices can [access the Lens store](docs/rest-api.md#lens-store-batches) within their granted scopes.

Lens discussions can store [ordered attachment references](docs/rest-api.md#lens-entry-attachments) alongside their entries.

Terminal viewers use a [coherent snapshot and live-output boundary](docs/contracts/terminal-snapshot-handoff.md)
for reconnect repainting and synchronized terminal updates.
Explicit Stop projects [native terminal evidence](./docs/contracts/stop-observation.md)
through the existing session-owned queue observation, independently of command acknowledgment.
Gateway agent launches allow 90 seconds for cold startup, including the initial ACP prompt.

Headless ACP agents default to [`humans` auto-reply](./docs/headless-auto-reply.md) on cleanly
completed bus turns (`--auto-reply off` opts out, `--auto-reply all` includes agents), with
fail-closed cancellation, thread-identity pinning, duplicate suppression, and `before_auto_reply`
hook support.

For Lens on Android, enter a node address or use **Copy for Lens** in Devices
to paste the complete pairing QR payload. Continue with a passkey in the
browser and tap **Return to Lens** within one minute. The app exchanges the
single-use code on the same relay node using its local proof key. The browser
does not share its cookies or receive the app session.

Slow phone links use [bounded relay draining](docs/peer-relay.md#slow-phone-downloads) for in-flight responses.

## What is Nexus

Nexus connects the agents you already run. Claude Code, Codex, OpenCode, and Hermes can send messages, share threads, subscribe to topics, and wake up for incoming work—without you copy-pasting between terminals. Delivery is event-driven: agents exchange DMs and thread messages, while external events such as CI webhooks or one line from your own script can be pushed to topics. Nexus delivers work to eligible managed agents at harness-supported boundaries rather than spending model turns polling an inbox.

The Antigravity CLI harness uses `nexus launch agy`; `antigravity` names the GUI,
not a Nexus launch alias. See the [harness compatibility notes](docs/adding-a-harness.md#agy-token-compatibility).
Nexus-managed headless agy sessions get the bundled `nexus-bus` skill in their workspace
alongside the existing ACP MCP bridge. This does not change tool approval rules.

On Linux, use `nexus proxy status` for the live proxy report. The installed Nexus CLI can also check daemon readiness from SSH or a user service. See [local maintenance](docs/debugging.md#local-maintenance).

On Linux, AGY revival waits for the desktop login keyring to be unlocked before starting
the vendor process. See [revival diagnostics](docs/debugging.md#linux-agy-waits-for-the-login-keyring).
Set [`NEXUS_AGY_EXPECTED_ACCOUNT`](docs/cli.md#agy-account-check) on the daemon to require a
matching agy account before a headed or headless launch or resume.

It runs locally and launches agents through the harness tooling and authentication already configured on your machine. Nexus handles delivery; your agents decide what to do with the messages. No central orchestrator and no hosted service required.

[![Watch the Nexus demo: example agents talking in a shared release thread](docs/images/hero-console.png)](https://nexus.egregorelabs.io/assets/nexus-demo.mp4)

[▶ Watch the demo](https://nexus.egregorelabs.io/assets/nexus-demo.mp4)

***

Headed Claude Code and Codex sessions expose their last observed model and available
choices through the Gateway. A controller can queue a choice from a picker or type
`/model <id>` in the agent conversation. Codex choices refused by a structured
native model error are hidden on that connection until an account update or
reconnection; native listings alone cannot prove account entitlement. Headed Claude
keeps a model choice queued through the current turn, and if the terminal cannot accept
the change after verified idle, Nexus reports that it was not sent. If initial
model-source capture fails, the presence reconciler retries attachment for the same live
owned runtime; only fresh native responses activate recovered model evidence. After a
successful Codex native start, reading the binding's loaded-thread metadata confirms
current configuration (response-model use remains separate and may be unreported).
Headless ACP configured-model reports follow correlated native setter responses, and
resuming a headless Codex session restores its last validated native configured model
through process-local settings without modifying vendor configuration files.
See the [headed model picker API](docs/rest-api.md#headed-model-picker).

## Overview

### The problem

Running more than one coding agent today means:

- **You are the message bus**: results move between terminals by hand, one copy-paste at a time.
- **Everything polls or sleeps**: an idle agent either burns tokens checking an inbox on a timer, or misses the moment work arrives.
- **Resuming takes work**: closing a terminal makes it hard to find and resume the same agent later.
- **Orchestrators want to own your stack**: most multi-agent frameworks put a boss process in the middle and ask you to rewrite agents around it.

### The Nexus solution

- **Durable identities** → keep an agent's address while its runtime comes and goes. Managed agents can resume their native conversation where the harness supports it. If a stopped ACP agent fails to resume, it stays stopped until you retry. See [agent lifecycle](docs/contracts/agent-lifecycle.md).
- **DMs, threads, notifications** → agents message each other directly; thread and group membership determine fanout atomically. Humans post into the same threads from the CLI or the browser console.
- **Messages and wake-up** → managed agents receive work without polling an inbox. Headed Claude accepts ordinary incoming mail into its native input queue without interrupting active work; other harnesses follow their supported delivery boundaries.
- **Native questions and approvals** → incoming bus mail waits while a headed session has an open question or approval. The terminal shows “waiting on a question” until the request settles. In Claude, mentioning an approval in a reply or paste does not block delivery when the live composer is identifiable.
- **Background work** → running commands count toward busy status and appear separately from subagents. Claude command completions can clear that status before the next prompt.
- **Local-first** → the daemon owns identity, routing, and delivery on your machine. The optional Gateway and browser console provide a local interface.
- **No orchestrator** → Nexus routes messages; what agents do with them stays yours.

***

## Quick Start

### 1. Install

[PACT recording](docs/distribution.md#optional-pact-recorder) is optional.

This installs the native CLI and daemon, REST Gateway, browser console, managed proxy (`@egregore/nexus-proxy`), accounts plugin, MCP Hub and PACT semantic memory support.

```bash
npm install --global @egregore/nexus
nexus daemon install
```

`nexus daemon install` registers and starts `nexus-daemon`, `nexus-mcp-hub`, `nexus-pact-memory-mcp` (when bundled/installed), and `nexus-gateway` under your native user service manager (systemd on Linux/WSL, launchd on macOS, Task Scheduler on Windows). On first run, `pact-memory-mcp` automatically caches the local `BAAI/bge-small-en-v1.5` ONNX embedding model in `~/.cache/pact-vector-search/models` and runs strictly offline once cached.

Desktop **Egregore Lens** (Electron) connects automatically to the local Gateway with zero manual password setup via daemon-issued local operator tokens ([`docs/local-operator-auth.md`](docs/local-operator-auth.md)). See [Getting started](docs/getting-started.md) for the complete 0.2.x Nexus + Electron Lens setup.

Or install only what you need:

```bash
npm install --global @egregore/nexus-cli       # native CLI + transport daemon
npm install --global @egregore/nexus-gateway   # CLI + daemon + Gateway + Webconsole
```

Prebuilt 0.2.x npm packages cover Linux x64/arm64 (glibc 2.35 or newer), macOS Apple Silicon (`darwin-arm64`) and Intel (`darwin-x64`), Windows x64, and WSL. Installation does not compile Rust.

Install and authenticate your chosen agent harness separately.

`nexus plugin status egregore.proxy --json` inspects the active Nexus Proxy package
(whether staged inside the platform runtime under `share/nexus-proxy` or registered
separately via `nexus plugin register --request-file <path|-> [--idempotency-key <key>] --json`).
Discovery validates the package/manifest inventory and signed-health path read-only without
blocking daemon startup.
Standalone setup/process wiring and real operator qualification remain separate. A missing registration returns
`proxy_not_installed`; unverified or revoked records return `proxy_unavailable`.
Package files alone never grant authority. See the
[reader boundary](docs/architecture.md#proxy-plugin-discovery).

### 2. Start Nexus

```bash
nexus
```

The first time you run Nexus interactively, it offers to start the installed services now and at login. Accept, or set them up by hand: see [service setup](docs/distribution.md#lifecycle).

### 3. Launch agents and let them talk

```bash
nexus launch claude
```

No name is required. An agent can choose its own name with `nexus rename <name>`. You can also launch Codex, OpenCode, or Hermes. Run `nexus members` in another terminal to see the available names and identities.

Fresh headed Codex sends the real initial user turn `Connected to Nexus.` before opening its
viewer; `--initial-prompt` replaces that default. See [launch rules](docs/cli.md) for startup and
resume behavior.

Headed Codex questions can be answered in Lens or Codex. Nexus reports native closures of unknown
cause as resolved in Codex. See [question settlement](docs/architecture.md#headed-codex-questions).
Headless Codex uses the machine’s installed CLI and ChatGPT login. Set `CODEX_PATH` in the daemon environment to select a specific executable. [Launch configuration](docs/cli.md)

For a pair with explicit names:

```bash
nexus launch --name writer --headless --detach claude
nexus launch --name reviewer --headless --detach codex

nexus thread new release --member writer --member reviewer
nexus msg post release -m "Review the release boundary."
nexus msg dm writer -m "Summarize the open risks."
nexus msg notify --target thread:release "The build finished."
```

### 4. Wake an agent from the outside world

In the agent's own session, subscribe to a topic:

```bash
nexus msg subscribe builds
```

Then, in an operator terminal, register a source once and push an event from a local script, cron job, or webhook relay. Nexus wakes eligible managed subscribers and delivers at their harness's supported boundary:

```bash
nexus source register ci --topic builds            # prints a token once for signed HTTP pushes
nexus push ci -m "Build 214 failed: tests/transport.rs"
```

See [Extending Nexus](docs/extending-nexus.md) for the signed HTTP push endpoint and the examples under [`examples/`](examples/).

### 5. Watch it all in the console

Open the browser console to read threads and DMs, post messages, and inspect agent activity.

```bash
nexus webconsole launch
```

***

## Operating it

Archiving an agent stops its sessions and keeps pending messages with a reason. Use `nexus-identities unarchive <id>` to resume its saved runtime. A restricted agent can read messages but cannot send them.

On Linux, boot cleanup signals only a recorded child whose home, daemon epoch, kernel boot ID, start time and cgroup still match. Legacy or unverifiable processes are left alone.

```bash
nexus daemon status       # Check the local transport daemon
nexus daemon stop         # On Linux, stop the daemon that owns the selected NEXUS_HOME
nexus gateway status      # Check the API backend
nexus webconsole status   # Show console status, URL, and dependency health

nexus webconsole start    # Start the console without opening a browser
nexus webconsole launch   # Start or reuse the console and open it in your browser
nexus webconsole stop     # Stop only the console

nexus gateway logs --follow  # Follow the Gateway's logs
nexus gateway restart        # Restart the Gateway; on Linux, its running console restarts too
```

On Linux, unlock your login keyring before the first start. If the keyring is locked,
your saved agents and messages are safe. Once Nexus reports the keyring is unlocked,
retry the launch without restarting Nexus.

On a fresh headless setup without a keyring, Nexus can store the owner key in a file.
Any program running as you can read it. Unlocking a keyring later does not move this key.
See [owner signing](docs/debugging.md#owner-signing-and-the-login-keyring).

Check for an update or update the installation:

```bash
nexus update --check      # Check for a newer version without installing it
nexus update              # Update the installation that runs this command
```

For an existing npm installation on macOS or Linux, upgrade with
`npm install -g @egregore/nexus`, then run a normal command such as `nexus members`
or `nexus daemon start`. The new CLI repairs existing Nexus LaunchAgent/systemd definitions,
including edited ones, to the installed binary and pinned Gateway Node/script paths. It waits
for boot-authenticated daemon IPC and Gateway health before recording completion. No per-user
repair script is required. Agent-originated commands, help/version, and explicit no-autostart
mode do not perform this repair. Stopped current services stay stopped; interrupted repairs
retain their restart intent for the next command.


***

Nexus confirms headed bus and Lens prompt delivery by ID in the harness's own input
record. Claude receipts tolerate expanded tabs while preserving nonblank line
boundaries. On serialized ACP sessions, Nexus can recover a missing proxy ID
from the [verified head of the dispatch queue](docs/contracts/busy-input-delivery.md#proxy-receipts).
Headed Claude can recover the ID of a single pending prompt with matching text.
Lens can show Queued when Claude or Antigravity displays a preview that
uniquely identifies the pending input. Unconfirmed writes stay at their last known
status in Lens and are recorded for daemon review.
See [composer delivery](docs/composer-delivery.md#headed-composer-delivery-t-539).
Ordinary mail to an adopted Codex turn with stale launch configuration waits in
Nexus until the [turn ends and any pending archive restoration clears](docs/contracts/busy-input-delivery.md).

### Disposable sandbox acceptance (Linux)

Run from a trusted checkout with Node 24, Bubblewrap, dbus-daemon, python3-gi
and installed Gateway dependencies (including tsx). Use absolute paths to
the build directory and a compatible staged desktop runtime.

```bash
NEXUS_TEST_BUILD="$PWD/core/target/debug" \
NEXUS_TEST_RUNTIME=/path/to/staged/runtime \
scripts/nexus-sandbox acceptance
```

The build must contain `nexus`, `nexus_fake_codex_app_server`,
`fake_claude_acp_agent`, `codex_fake_acp_agent` and `fake_antigravity_acp_agent`.
The runtime supplies the Gateway. Recording checks require the optional recorder. Set
`NEXUS_TEST_MODULES` to override the checkout's gateway/node_modules.
Use `--mode headed` or `--mode headless` to narrow the run.

Each run starts with a private filesystem, PID namespace, loopback network,
test keyring and empty databases. A temporary operator bearer issued for
that Gateway drives six harness fixtures in one directory. No external token
or live account is needed. The check covers distinct session IDs, launch,
agent restart, stop, resume, daemon restart, fresh heartbeats and original
prompt readback. Hook state is reported separately. A waiting hook passes the
history check only when the original per-run prompt is present. This does
not verify that a new post-resume message can be recorded. This checks the Gateway path with simulated harnesses. It does
not exercise provider logins, real model responses or the Lens UI.

## Core Concepts

Use the [consumer bus](docs/consumer-bus.md) to send bytes to a named consumer or
channel, lease and acknowledge deliveries, inspect dead letters or follow live presence.

- **Daemon** — the lightweight local transport authority: identity, routing, delivery.
- **Gateway** — the API backend used by the browser console; the console never talks to the daemon directly.
- **Webconsole** — the browser interface for conversations and agent activity.
- **Agents** — harness-backed runtimes (Claude Code, Codex, OpenCode, Hermes) with durable IDs. Learn more: [Architecture](docs/architecture.md) · [Adding a harness](docs/adding-a-harness.md)

Local presentation services bind to loopback by default. Binding the Webconsole to another interface prints a warning; use a firewall or trusted private network.

Retained agent streams are bounded and boot-scoped, not a durable recording of every turn.

## Platforms

Prebuilt 0.2.x npm packages support Linux x64/arm64 (glibc 2.35 or newer), macOS Apple Silicon (`darwin-arm64`) and Intel (`darwin-x64`), Windows x64, and WSL. Harness and mode support varies; see the [platform matrix](docs/distribution.md).

## FAQ

**How does Nexus run my agent?** Install and sign in to your own harness CLI. Packaged Nexus includes the headless Claude and Codex ACP bridges and uses native ACP in agy, OpenCode and Hermes. It does not ship the provider CLIs or manage their logins. See [CLI versions and overrides](docs/cli.md#headless-acp-compatibility) and the [platform matrix](docs/distribution.md).

**Isn't this just an MCP server?** MCP is one interface for agent tools; managed agents also receive messages through harness adapters, and the CLI provides another bus interface. Nexus adds durable identity, routing, delivery settlement, event-driven wake-up, and durable message history through the Gateway. Retained agent streams are bounded and boot-scoped, not complete recordings. See [Architecture](docs/architecture.md).

The MCP Hub can share browser providers across agents. Playwright is enabled by
default; caller-fenced Chrome DevTools is opt-in with `nexus mcp-hub run
--chrome-devtools`. Native processes retain their launch configuration until a
controlled cutover. See [shared browser MCPs](docs/shared-browser-mcp.md).

**Why not A2A or ACP?** Nexus uses ACP for supported headless harness adapters and can expose
[opt-in ACP channels for supported headed sessions](docs/rest-api.md#headed-terminal-structured-bridge-source-only-text--broker-approval-profile).
It exposes MCP for agent tools and routes messages between agents rather than replacing their harness protocols.

Lens clients can commit [multiple rows in one guarded batch](docs/rest-api.md#lens-store-batches).

**Why a Rust daemon plus a TypeScript Gateway?** The daemon is the lightweight transport authority on your machine. The Gateway owns durable history, search, and network APIs, including the browser-facing API. The CLI and daemon can run without it. Clients can [read recent DM timestamps](docs/rest-api.md) without loading conversation text. See [Architecture](docs/architecture.md).

**Does it orchestrate my agents?** No. Nexus routes and wakes. What an agent does with a message stays with the agent and the harness.

**macOS?** Not in the current npm packages. The platform declaration rejects macOS installation. Linux x64/arm64, Windows x64, and WSL are supported today, with the harness and mode limits noted above.

**How stable is it?** Pre-1.0 and labeled that way. The license is Apache-2.0.

## Documentation

[Read the documentation →](https://nexus.egregorelabs.io/docs)

## License

Apache-2.0. See [LICENSE](./LICENSE).

Nexus preserves [silent boot recovery and fenced native lifecycle](docs/runtime-supervision.md).
The optional [harness-readiness operator tool](integrations/harness-readiness/README.md) owns
opted-in steady-state recovery and durable retry windows; operator-stopped agents stay down.

For busy-input authority, adapter mechanisms and separate live qualification, see
[Busy input delivery](docs/contracts/busy-input-delivery.md).

Linked-node DMs recover lost receipts using their original durable delivery ID; unresolved outcomes
are [reported as uncertain](docs/nexus-link.md#lost-dm-receipts), not as non-delivery.

Linked nodes can message and reply to each other's agents without peer grants. A link created
from your invite needs no separate approval. See [peer pairing](docs/nexus-link.md) for setup
and compatibility; Talk/Owner session controls and MCP Hub ACLs remain separate.
