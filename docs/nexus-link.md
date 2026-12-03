# Headless Peer Pairing (`nexus-link`)

[← Nexus docs](README.md)

`nexus-link` (`gateway/scripts/nexus-link.mjs`) is a dependency-free Node.js (`>= 20`) CLI helper for
pairing two Nexus nodes and managing Talk-only or Owner peer links without a UI.

It reads `${NEXUS_HOME:-~/.nexus}/gateway.json`, refuses non-loopback URLs, and talks **only** to
your local Gateway over loopback.

## Authentication

- **Local auth mode (default on loopback):** Loopback requests act as the local operator; no
  cookie or local-IPC token is needed (`nexus-link` never sends `x-nexus-local-ipc-token`).
- **Remote-human mode:** If the Gateway returns `401` or `403`, either restart the Gateway in
  local auth mode or log in on loopback (`/api/login`) and pass `--cookie-file <path>` (or set
  `NEXUS_LINK_COOKIE`) containing both `nexus_human` and `nexus_csrf`. `nexus-link` sends
  `x-nexus-csrf` automatically on mutating requests.

## Earl (Linux) ↔ Milan (macOS) Talk-Only Runbook

Assume **Earl** wants to pair his Linux node (`earl`) with **Milan**'s macOS node (`milan`) in
least-privilege `talk` mode.

### 1. Earl creates an invite

Earl invites Milan and bundles a grant for his local agent `<earl-agent>` (agent names are
resolved to their `a_*` `agentId` automatically via `GET /api/v1/members`):

```bash
nexus-link invite --mode talk --node milan --grant agent:<earl-agent> --ttl 15m
```

If Earl's Gateway does not advertise a public URL, pass `--public-url https://<earl-reachable-url>`
to generate an `nxinvite_...` code. Send the printed `nxinvite_...` code to Milan out-of-band.

### 2. Milan accepts the invite

On Milan's node:

```bash
nexus-link accept <nxinvite_...>
```

Milan's Gateway connects outbound to Earl's node with `approval=pending`.

### 3. Earl approves Milan's link

On Earl's node:

```bash
nexus-link approve milan
```

### 4. Milan grants Earl access to Milan's agent

Talk-only access is asymmetrical until each side grants what it wants to expose. On Milan's node,
grant Earl access to `<milan-agent>`:

```bash
nexus-link grant earl agent <milan-agent>
```

(Optional: restrict capabilities with `--cap dm,session.read`.)

### 5. Earl shares a thread with Milan

On Earl's node, share a local thread across the approved link:

```bash
nexus-link share milan <thread>
```

### 6. Verify the link and remote roster

On either node, check the peer link table and details:

```bash
nexus-link list
nexus-link show milan
```

Verify that remote agents appear in the local Nexus roster as `<agent>@milan` (and `<agent>@earl`
on Milan's side):

```bash
nexus members
```

You can now DM `<agent>@milan` or converse in the shared `#<thread>`.

## Command Reference

| Command | Gateway Route | Purpose |
|---|---|---|
| `invite [--mode talk\|owner] [--node <name>] [--grant agent:<nameOrId>\|thread:<name>]... [--ttl 15m] [--public-url <url>]` | `POST /api/v1/links/invites` | Create a single-use invite code/token |
| `accept <nxinvite_...>` | `POST /api/v1/links/accept` | Accept an invite code and dial outbound |
| `list` | `GET /api/v1/links` | List peer links (`node`, `mode`, `direction`, `approval`, `connected`, `url`) |
| `show <node>` | `GET /api/v1/links/:node` | Inspect link status, grants, shared threads, and remote agents |
| `approve <node>` | `POST /api/v1/links/:node/approve` | Approve a pending inbound peer link |
| `refuse <node>` | `POST /api/v1/links/:node/refuse` | Refuse a link and revoke all its grants |
| `grant <node> agent <nameOrId> [--cap ...]` | `POST /api/v1/links/:node/grants` | Grant access to a local agent (resolves name → `agentId`) |
| `grant <node> thread <name> [--cap ...]` | `POST /api/v1/links/:node/grants` | Grant access to a local thread |
| `revoke <node> [agent\|thread <id>]` | `DELETE /api/v1/links/:node/grants[/...]` | Revoke all grants or one agent/thread grant |
| `share <node> <thread>` | `POST /api/v1/links/:node/threads` | Share a local thread across the link |
| `unshare <node> <thread>` | `DELETE /api/v1/links/:node/threads/:thread` | Unshare a thread from the link |
| `invites` | `GET /api/v1/links/invites` | List created peer invites |
| `invite-revoke <id>` | `DELETE /api/v1/links/invites/:inviteId` | Revoke an unused invite |
| `remove <node>` | `DELETE /api/v1/links/:node` | Remove a peer link |

Global flags: `--json` (raw JSON output), `--cookie-file <path>`, `--help` / `-h`.
Exit codes: `0` success, `1` usage/discovery error, `2` HTTP/connection error.
