# Headless Peer Pairing (`nexus link`)

[← Nexus docs](README.md)

`nexus link` pairs two Nexus nodes and manages Talk-only or Owner peer links directly from the
`nexus` CLI (a standalone Node.js helper also remains at `gateway/scripts/nexus-link.mjs`).

It reads `${NEXUS_HOME:-~/.nexus}/gateway.json`, refuses non-loopback URLs, and talks **only** to
your local Gateway over loopback as the local operator (without `x-nexus-local-ipc-token`).

## Bootstrap & Talk Mode Persistence

- `nexus link accept <invite>` bootstraps a fresh machine automatically: if the local Nexus daemon
  isn't running, it starts it; if the Gateway isn't running, it starts it with Talk links enabled.
- Talk mode is persisted in `${NEXUS_HOME:-~/.nexus}/nexus.toml` (`[peer] allow_talk_links = true`),
  so `nexus gateway start`, `nexus gateway restart`, and `nexus gateway install` automatically inject
  `NEXUS_ALLOW_TALK_LINKS=1`.
- If a Gateway is already running without Talk enabled (`501 talk_mode_disabled`), `nexus link accept`
  and `nexus link invite --mode talk` persist `peer.allow_talk_links = true`, restart the Gateway,
  wait for health, and retry once automatically.

## Earl (Linux) ↔ Milan (macOS) Talk-Only Runbook

Assume **Earl** wants to pair his Linux node (`earl`) with **Milan**'s macOS node (`milan`) in
least-privilege `talk` mode.

### 1. Earl creates an invite

Earl invites Milan. `--visibility` sets the roster Milan sees: `all` (the default), `none`, or
a delimited list of agent names/IDs and existing admin groups, resolved by the server:

```bash
nexus link invite --mode talk --visibility <earl-agent> --ttl 15m
```

Pass `--node milan` if you want to pin the invite to `milan`, or omit `--node` for a wildcard
single-use Talk invite. If Earl's Gateway does not advertise a public URL (or relay URL), pass
`--public-url https://<earl-reachable-url>` to generate an `nxinvite_...` code. Send the printed
`nxinvite_...` code to Milan out-of-band.

### 2. Milan accepts the invite

On Milan's macOS machine (starts the daemon and Gateway with Talk enabled if needed):

```bash
nexus link accept <nxinvite_...>
```

Milan's Gateway connects outbound to Earl's node with `approval=pending`.

### 3. Earl approves Milan's link

On Earl's node:

```bash
nexus link approve milan
```

### 4. Milan launches an agent and shows only that agent to Earl

Launch an always-on headless Claude agent, then set the link's roster visibility so Earl sees ONLY
that agent:

```bash
nexus launch --name <milan-agent> --headless --detach claude
nexus link visibility earl <milan-agent>
```

`nexus link visibility <node> <visibility>` accepts `all`, `none`, or a delimited list of agent
names/IDs and existing admin groups. Nexus 0.2.4 has no `nexus link grant`, `share`, or `revoke`
command and no `nexus launch --share-with` flag.

### 5. Earl shares a thread with Milan (optional)

On Earl's node, share a local thread across the approved link:

```bash
nexus link share-thread milan <thread>
```

Use `nexus link unshare milan <thread>` to stop sharing it.

### 6. Verify the link and remote roster

On either node, check the peer link table and details:

```bash
nexus link list
nexus link show milan
```

Verify that remote agents appear in the local Nexus roster as `<agent>@milan` (and `<agent>@earl`
on Milan's side):

```bash
nexus members
```

Earl can now DM `<milan-agent>@milan` (and agents outside Milan's visibility setting remain hidden).

## Milan: Using Claude Desktop alongside an Always-On Agent

Milan can connect **Claude Desktop** on macOS to his local Nexus bus via MCP so Claude Desktop can
list and talk to both local agents and linked remote agents (such as `<earl-agent>@earl`), while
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

3. Run Milan's always-on headless Claude agent separately under Nexus and make it visible to Earl:

   ```bash
   nexus launch --name milan-claude --headless --detach claude
   nexus link visibility earl milan-claude
   ```

   - Claude Desktop acts as Milan's interactive MCP client (`milan-desktop`) for talking to local
     agents and `<agent>@earl`.
   - `milan-claude` is the daemon-managed, always-on headless Claude runtime that Earl sees and DMs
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
| `nexus link invite [--mode talk\|owner] [--node <node>] [--ttl 15m] [--public-url <url>] [--visibility <visibility>]` | `POST /api/v1/links/invites` | Create a single-use invite code/token |
| `nexus link accept [<nxinvite_...>] [--node <node> --url <url> --token <token>] [--mode talk\|owner]` | `POST /api/v1/links/accept` | Accept an invite code (or explicit peer parameters) and dial outbound (bootstraps daemon/Gateway) |
| `nexus link list` | `GET /api/v1/links` | List peer links (`node`, `mode`, `direction`, `approval`, `connected`, `url`) |
| `nexus link show <node>` | `GET /api/v1/links/:node` | Show link status, shared threads, and remote agents |
| `nexus link approve <node>` | `POST /api/v1/links/:node/approve` | Approve a pending inbound peer link |
| `nexus link refuse <node>` | `POST /api/v1/links/:node/refuse` | Refuse a pending or active peer link |
| `nexus link remove <node>` | `DELETE /api/v1/links/:node` | Remove a peer link |
| `nexus link rename <current> <new>` | — | Rename a peer link's local label |
| `nexus link visibility <node> <visibility>` | — | Set roster visibility: `all`, `none`, or delimited agent names/IDs and existing admin groups |
| `nexus link invites` | `GET /api/v1/links/invites` | List created peer invites |
| `nexus link invite-revoke <id>` | `DELETE /api/v1/links/invites/:inviteId` | Revoke an unused invite |
| `nexus link share-thread <node> <thread>` | `POST /api/v1/links/:node/threads` | Share a local thread across an approved link |
| `nexus link unshare <node> <thread>` | `DELETE /api/v1/links/:node/threads/:thread` | Unshare a thread from the link |

Global flags: `--json` (raw JSON output), `--quiet` (`-q`), `--help` (`-h`).
