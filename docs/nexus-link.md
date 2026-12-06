# Headless Peer Pairing (`nexus link`)

[← Nexus docs](README.md)

`nexus link` pairs two Nexus nodes and manages Talk-only or Owner peer links directly from the
`nexus` CLI (a standalone Node.js helper also remains at `gateway/scripts/nexus-link.mjs`).

It reads `${NEXUS_HOME:-~/.nexus}/gateway.json`, refuses non-loopback URLs, and talks **only** to
your local Gateway over loopback as the local operator (without `x-nexus-local-ipc-token`).

## Nexus 0.2.3 link renewal

Update both nodes to Nexus 0.2.3 before pairing. This is a one-time minimum link-protocol
boundary: 0.2.2 and older cannot link to 0.2.3. Previously stored links remain listed with a
renewal message; remove them and create a new invite after updating both nodes. Old invites
cannot establish a new link. Later releases retain compatibility with this same minimum
protocol; the application release number is not an exact-match pairing requirement.

## Lost DM receipts

If a peer socket is replaced or a DM RPC times out after transmission, the Gateway makes a bounded
receipt-recovery attempt with the original delivery ID and exact recipient on the same approved
link generation. The receiver's durable idempotency fence returns the original receipt without
delivering a second message. Other peer RPCs are not automatically replayed.

If recovery cannot establish the outcome, the request returns `peer_delivery_uncertain` (504), not
"not delivered". A retry must use the original idempotency key; a new key is a new message and may
duplicate an already-delivered effect. Recovery does not queue messages for an offline node or
cross a revoked, rotated, renamed or replaced peer link.

## Diagnosing a flapping peer link

For a short diagnostic window, set `NEXUS_PEER_LIFECYCLE_TRACE=1` on the Gateway process at
both ends and capture its stderr privately. The default is off. Filter the JSON lines for
`nexus.peer.` events and keep both hosts' timestamps. Connection IDs correlate a dial, an
attachment, a verified handshake and a close within one Gateway process; they aren't shared
across hosts or restarts. A repeated handshake can occur on the same socket. A verified
handshake is local evidence, not proof the remote side received an acknowledgement.

The trace reports the numeric WebSocket close code and, when observed by the Gateway, a
fixed local cause such as replacement or heartbeat timeout. An unknown cause does not
identify the initiator. The trace does not include raw close reasons, credentials, URLs,
or message payloads. Remove the environment variable after collecting the diagnostic window.
## Receiver failures after a committed DM

A peer DM's `messageId` acknowledges durable acceptance, not completion of a model turn. If the
receiver later records a terminal injection failure, the original receipt remains valid. Nodes
supporting failure reports send a separate `peer.delivery.failure` notification to the original
sender's immutable agent ID, or to the explicit local operator mail sink. A same-name replacement
does not receive an old agent's notice.

The notification body is bounded JSON with `localMessageId`, `remoteMessageId`,
`failedRecipientAgentId`, `reportId`, `attempt`, and the fixed code `receiver_delivery_failed`.
It describes that attempt, not the current outcome of a later retry. Provider error text and
credentials are never included. A failure notice does not automatically resend the DM.

Reports are committed with the receiver's delivery projection and retried by their original
report ID after disconnection, a lost report ACK or Gateway restart. They require the exact
approved link generation and the sender's original durable receipt; absent or legacy identity
proofs are not reconstructed from names. Admission refuses revoked/replaced link generations.
Both Gateways need this feature; unsupported peers cannot return these notices. This path covers
peer DMs only, not shared-thread or IM delivery failures.

The outbox admits at most 4096 pending reports and retains at most 4096 completed/superseded
records. Admission failure backpressures projection acknowledgements instead of dropping a
failure. Each background pass sends at most 16 reports, with a three-second RPC timeout per report.
None of this changes the original DM acceptance response.

## Per-peer agent visibility

With no visibility option, every local agent is visible. Set the starting selection when
creating an invite, without another command after acceptance:

```bash
nexus link invite --visibility "BEACON"
nexus link invite --visibility "BEACON,a_existing_agent,existing-team"
nexus link invite --visibility "none"
```

Change your node's selection for an existing peer with the same vocabulary:

```bash
nexus link visibility milan "BEACON,existing-team"
nexus link visibility milan all
```

Selections accept exact local agent names, immutable agent IDs and existing groups assigned
through `nexus admin group`. Commas, semicolons, pipes and whitespace delimit selectors. Names
are resolved to agent IDs when the selection is saved; group names retain their current Core
membership when a roster or DM is checked. Unknown selectors refuse rather than exposing all.
The bounded first implementation accepts 512 selectors, including at most 32 groups.

To change an explicit list without retyping it, use `--add` and `--remove`. Both take the same
selectors, can be repeated, and cannot be combined with a full replacement value:

```bash
nexus link visibility milan --add BEACON --add existing-team
nexus link visibility milan --remove a_existing_agent
nexus link visibility milan --add BEACON --remove old-team
```

The Gateway applies the change in one transaction, so concurrent changes are not lost. Adding to
`none` starts a list, and removing the last entry sets `none`. Adding while visibility is `all`
changes nothing. Removing while it is `all` is refused, because the setting cannot express "all
except" and a fixed list would stop new agents being shared; set an explicit list first. Added
groups must exist; removals may name agents or groups that no longer exist, and selectors that
are not in the list are reported as unchanged. A selector in both `--add` and `--remove` is an
error. If a removed agent is still in a listed group, the output warns that it stays visible.

Your selection filters only the agents your node exports to that peer; it does not change the
other node's selection. Hidden agents are omitted from that peer's roster and incoming DMs to
their name or ID return `recipient not found`. Talk/Owner modes, operator mail, shared-thread
semantics, admin checks and MCP Hub ACLs retain their existing rules.

## Bootstrap & Talk Mode Persistence

- `nexus link accept <invite>` bootstraps a fresh machine automatically: if the local Nexus daemon
  isn't running, it starts it; if the Gateway isn't running, it starts it with Talk links enabled.
- Talk mode is persisted in `${NEXUS_HOME:-~/.nexus}/nexus.toml` (`[peer] allow_talk_links = true`),
  so `nexus gateway start`, `nexus gateway restart`, and `nexus gateway install` automatically inject
  `NEXUS_ALLOW_TALK_LINKS=1`.
- If a Gateway is already running without Talk enabled (`501 talk_mode_disabled`), `nexus link accept`
  and `nexus link invite --mode talk` persist `peer.allow_talk_links = true`, restart the Gateway,
  wait for health, and retry once automatically.

## Owner (Linux) ↔ Milan (macOS) Talk-Only Runbook

Assume **Owner** wants to pair his Linux node (`owner`) with **Milan**'s macOS node (`milan`) in
least-privilege `talk` mode.

### 1. Owner creates an invite

Owner creates a single-use invite. No agent or thread grants are needed:

```bash
nexus link invite --mode talk --ttl 15m
```

Pass `--node milan` to pin the invite to that peer name, or omit it for a wildcard Talk invite.
Use `--public-url https://<owner-reachable-url>` when the Gateway does not advertise a reachable
Gateway or relay URL. Send the printed `nxinvite_...` code to Milan out of band.

### 2. Milan accepts and launches an agent

```bash
nexus link accept <nxinvite_...>
nexus launch --name <milan-agent> --tui claude
```

Accepting Owner's own invite approves the authenticated link without a separate `link approve`
step. Once connected, either node can DM any agent on the other node, and every recipient can
reply. The remote roster includes all local agents; it is not filtered by grants.

```bash
nexus link list
nexus members
nexus dm <milan-agent>@milan -m "Hello"
```

### 3. Share a thread (optional)

Thread sharing establishes the transport mapping to the remote thread, not an access grant:

```bash
nexus link share-thread milan <thread>
```

Messages and replies on that mapped thread require no peer grants. Thread IDs, duplicate
suppression and explicit unshare still prevent accidental retargeting or duplicate delivery.

### Existing links and compatibility

Existing approved links retain their tokens, UUID pins, local aliases and link IDs. Existing
invite-created inbound pending links are promoted only when a consumed local invite proves the
same pairing token. Refused links and unrelated manually pending links are not re-enabled.
Existing grant rows are retained as legacy data; messaging never consults them. Non-messaging
session controls retain their existing Talk/Owner policy, and Hub ACLs and admin tiers are
unchanged. A peer still running an older release may enforce its older grant or approval rules;
upgrade both nodes for symmetric grant-free messaging.

Grant/share-agent/revoke commands and `/api/v1/links/:node/grants` routes are removed.
`invite-revoke`, link refusal/removal, and thread share/unshare remain distinct operations.

## Milan: Using Claude Desktop alongside an Always-On Agent

Milan can connect **Claude Desktop** on macOS to his local Nexus bus via MCP so Claude Desktop can
list and talk to both local agents and linked remote agents (such as `<owner-agent>@owner`), while
his always-on agent runs headlessly under Nexus on the same account:

1. Find the absolute path to your `nexus` binary:

   ```bash
   which nexus
   ```

2. Add the Nexus MCP server to `~/Library/Application Support/Claude/claude_desktop_config.json`
   (verify flags with `nexus mcp --help`):

   ```json
   {
     "mcpServers": {
       "nexus": {
         "command": "/ABSOLUTE/PATH/TO/nexus",
         "args": ["mcp", "--as", "milan-desktop", "--project", "default"]
       }
     }
   }
   ```

   Restart Claude Desktop after editing the config file.

3. Run Milan's always-on headless Claude agent separately under Nexus:

   ```bash
   nexus launch --name milan-claude --headless --detach claude
   ```

   - Claude Desktop acts as Milan's interactive MCP client (`milan-desktop`) for talking to local
     agents and `<agent>@owner`.
   - `milan-claude` is the daemon-managed, always-on headless Claude runtime that Owner sees and DMs
     as `milan-claude@milan`.

## Node-Name Collisions

Peer node names must be unique across your node and its links:

- If an invite's node name equals your local node name or an existing link, `accept` / `add` refuses
  with `409 node_name_conflict` and suggests an alias (e.g. `<name>-2`).
- If a dialer connects to a wildcard Talk invite while claiming the host's own node name or an
  already-linked node name, the host refuses the connection and leaves the invite unconsumed.
- To resolve a hostname collision (for example, two machines both named `macbook`), set a distinct
  `NEXUS_NODE_NAME=<alias>` in the Gateway environment and retry.
- Local agent names containing `@` are rejected (`name@node` is reserved for linked remote agents).

## Command Reference

| Command | Gateway Route | Purpose |
|---|---|---|
| `nexus link invite [--mode talk\|owner] [--node <name>] [--ttl 15m] [--public-url <url>]` | `POST /api/v1/links/invites` | Create a single-use invite code/token |
| `nexus link accept <nxinvite_...>` | `POST /api/v1/links/accept` | Accept an invite code and dial outbound (bootstraps daemon/Gateway) |
| `nexus link list` | `GET /api/v1/links` | List peer links (`node`, `mode`, `direction`, `approval`, `connected`, `url`) |
| `nexus link show <node>` | `GET /api/v1/links/:node` | Inspect link status, shared threads, and remote agents |
| `nexus link approve <node>` | `POST /api/v1/links/:node/approve` | Approve a pending inbound peer link |
| `nexus link refuse <node>` | `POST /api/v1/links/:node/refuse` | Refuse a link |
| `nexus link remove <node>` | `DELETE /api/v1/links/:node` | Remove a peer link |
| `nexus link invites` | `GET /api/v1/links/invites` | List created peer invites |
| `nexus link invite-revoke <id>` | `DELETE /api/v1/links/invites/:inviteId` | Revoke an unused invite |
| `nexus link share-thread <node> <thread>` | `POST /api/v1/links/:node/threads` | Share a local thread across the link |
| `nexus link unshare <node> <thread>` | `DELETE /api/v1/links/:node/threads/:thread` | Unshare a thread from the link |

Global flags: `--json` (raw JSON output), `--quiet` (`-q`), `--help` (`-h`).
