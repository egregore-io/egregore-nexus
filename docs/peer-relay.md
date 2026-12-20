# Gateway Peer Relay (`/api/v1/peer/relay`)

The peer relay lets two NATed Nexus nodes connect their Remote Talk peer links through a public VPS node without exposing either home Gateway directly to the internet. The VPS relay acts purely as an opt-in byte-splice forwarder: it hosts no agents, parses no peer frames, and never touches `peer_links`, `peer_grants`, or ACL state.

## Default Pure-Relay Deployment (`node.egregorelabs.io`)

- **Node name**: `egregore`
- **Public URL**: `https://node.egregorelabs.io`
- **Auth mode**: `remote-human` (implied automatically by `NEXUS_PUBLIC_URL=https://node.egregorelabs.io`)
- **Gateway environment**:
  ```bash
  NEXUS_PEER_RELAY=1
  NEXUS_NODE_NAME=egregore
  NEXUS_PUBLIC_URL=https://node.egregorelabs.io
  NEXUS_REMOTE_TUNNEL_SNI_PORT=4443
  HOST=0.0.0.0
  ```
  Bind `HOST=0.0.0.0` only on the internal Docker network; never expose port `4100` or `4443` directly to the public internet.

## Traefik Routing Rule

Expose **only** the peer relay endpoint, the remote tunnel control endpoint, and wildcard `*.node.egregorelabs.io` tunnel subdomains publicly, with **no** path stripping:

```text
Host(`node.egregorelabs.io`) && (Path(`/api/v1/peer/relay`) || Path(`/api/v1/remote/tunnel`))
HostRegexp(`^[0-9a-f]{8}-[0-9a-f]{4}-[45][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}\.node\.egregorelabs\.io$`)
```

### Relay-Blind Path 2: Traefik TCP SNI Passthrough (`tls.passthrough: true`)

To make the VPS relay cryptographically blind to tunneled HTTP/WS traffic, configure Traefik's `websecure` (`:443`) entrypoint with a **TCP router** (`tls.passthrough: true`) for `*.node.egregorelabs.io` forwarding raw TLS bytes directly to `nexus-relay:4443` (`NEXUS_REMOTE_TUNNEL_SNI_PORT=4443`), while keeping the HTTP router on `node.egregorelabs.io` for `/api/v1/peer/relay` and `/api/v1/remote/tunnel`:

```yaml
tcp:
  routers:
    nexus-tunnel-sni:
      entryPoints: ["websecure"]
      rule: "HostSNIRegexp(`^[0-9a-f]{8}-[0-9a-f]{4}-[45][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}\\.node\\.egregorelabs\\.io$`)"
      tls:
        passthrough: true
      service: nexus-relay-sni
  services:
    nexus-relay-sni:
      loadBalancer:
        servers:
          - address: "nexus-relay:4443"
```

When `NEXUS_REMOTE_TUNNEL_SNI_PORT` is active:
- `TunnelRelay` inspects only the unencrypted TLS ClientHello SNI header (`parseTlsClientHello`), never decrypts TLS, and pipes raw ciphertext frames (`tcp.open` / `tcp.data` / `tcp.close`) to the target node.
- `TunnelRelay` sets `relayBlind: true` on `tunnel.registered`. `TunnelClient` refuses plaintext `http.req.start` (`503 relay_blind_required`) and `ws.open` (`1008 relay_blind_required`) frames to prevent relay downgrade attacks.
- Each home node provisions its own per-node leaf certificate via RFC 8555 ACME `TLS-ALPN-01` (`acme-tls/1`, `NEXUS_REMOTE_ACME_DIRECTORY_URL`, stored `0600` under `${NEXUS_HOME}/remote-tls/<nodeId>/`), terminating HTTPS and WSS inside the node itself.

For HTTPS on the apex `node.egregorelabs.io` control endpoint (or legacy HTTP-terminated fallback when `NEXUS_REMOTE_TUNNEL_SNI_PORT` is unset), configure Traefik ACME DNS-01 certificates alongside wildcard DNS (`*.node.egregorelabs.io -> <VPS IP>`).

All admin routes (`/api/v1/relay/members`, `/api/v1/relay/status`, etc.) remain internal-only and are rejected at the Gateway edge if any `x-forwarded-*` / `forwarded` / `via` proxy headers or non-loopback sockets are present. Furthermore, inbound tunneled HTTP requests to `/api/v1/relay/*` or `/api/v1/remote/tunnel` are refused with `403`, and tunneled WebSocket upgrades are restricted to `/api/agui/ws`, `/api/v1/agent-sessions/:id/events`, and `/api/v1/agents/:id/acp`.

## Remote Owner-Device Reverse Tunnel (`/api/v1/remote/tunnel`)

When `NEXUS_PEER_RELAY=1` (or `NEXUS_REMOTE_TUNNEL=1`) is enabled on the Relay node, it also accepts outbound reverse-tunnel registrations on `/api/v1/remote/tunnel`:

1. The Relay sends `{ t: "tunnel.challenge", nonce }`.
2. The Node signs `"nexus-remote-tunnel-v1|<nodeId>|<keyEpoch>|<nonce>"` with its Ed25519 node signing identity (`loadOrCreateNodeSigningIdentity`).
3. The Relay verifies the signature, enforces TOFU key pinning in `remote_tunnel_nodes` (rejecting mismatched key fingerprints unless `keyEpoch` strictly increases), and replies `{ t: "tunnel.registered", nodeId, publicUrl: "https://<nodeId>.node.egregorelabs.io", heartbeatIntervalMs }`.
4. Optional bearer token gating on `/api/v1/remote/tunnel` can be enabled with `NEXUS_REMOTE_TUNNEL_REQUIRE_TOKEN=1` (reusing `peer_relay_members` tokens via `Authorization: Bearer nxrelay_<secret>`).
5. On the Node side, Remote Access defaults to `carrierMode: "relay"` with `DEFAULT_REMOTE_RELAY_URL = "https://node.egregorelabs.io"` (overridable via `NEXUS_REMOTE_RELAY_URL` / `NEXUS_PEER_RELAY_URL` or any self-hosted relay URL in Settings). Toggling Remote Access OFF immediately tears down the tunnel and aborts all active HTTP/SSE/WS streams.

## Minting Relay Member Tokens (Loopback Only)

Because the relay runs in `remote-human` mode, the operator logs in over direct loopback inside the VPS and mints `nxrelay_` tokens over `http://127.0.0.1:4100` with no proxy headers:

```bash
# 1. Bootstrap an admin login session on direct loopback (saves nexus_human + nexus_csrf cookies)
curl -fsS -c cookies.txt -X POST http://127.0.0.1:4100/api/login \
  -H 'content-type: application/json' \
  -d '{"name":"owner","password":"<admin-password>"}'

# 2. Extract the CSRF token from cookies.txt and mint a relay member token (shown once)
CSRF=$(awk '$6=="nexus_csrf"{print $7}' cookies.txt)
curl -fsS -b cookies.txt -X POST http://127.0.0.1:4100/api/v1/relay/members \
  -H "x-nexus-csrf: ${CSRF}" \
  -H 'content-type: application/json' \
  -d '{"label":"owner-laptop"}'

# 3. List members (hashes are never returned) or inspect stats
curl -fsS -b cookies.txt http://127.0.0.1:4100/api/v1/relay/members
curl -fsS -b cookies.txt http://127.0.0.1:4100/api/v1/relay/status

# 4. Revoke a member (immediately closes all of its live listener/dialer/spliced sockets)
curl -fsS -b cookies.txt -X DELETE http://127.0.0.1:4100/api/v1/relay/members/<memberId> \
  -H "x-nexus-csrf: ${CSRF}"
```

## Security Properties & Limits

- **Off by default**: disabled unless `NEXUS_PEER_RELAY=1`; upgrades on `/api/v1/peer/relay` return `404` when disabled.
- **No frame inspection or grants**: forwards binary and text WebSocket frames verbatim; end-to-end encryption runs inside the spliced stream.
- **Slot IDs are secrets**: listeners choose a base64url slot ID (`>= 22` chars / 128-bit entropy) carried inside invites; dialers (`x-nexus-relay-role: connect`) need no member token, only the secret slot ID.
- **Member authentication**: `listen` and `accept` connections require `Authorization: Bearer nxrelay_<secret>` matching an unrevoked `peer_relay_members` row (SHA-256 + `timingSafeEqual`), and `accept` must belong to the same member that owns the slot.
- **Abuse bounds**: `4 MiB` max frame (`MAX_PEER_FRAME_BYTES`), `4` max listeners per member and `128` max total listeners (counting live and pending listener upgrades; same-slot replacement reuses its existing slot), `16` concurrent sessions per member, `4` pending dialers per slot, `64` max early frames and `1 MiB` max early bytes per pending dialer (`16 MiB` global pending byte budget; overflow closes dialer with `4413`), `8 MiB` max outbound socket `bufferedAmount` (overflow closes both spliced sides with `4413`, or closes a stalled listener with `4413` and the dialer with `4404`), `10 s` dialer accept timeout (`4408`), `60 s` idle timeout (`4408`), `2 MiB/s` rate cap with `4 MiB` burst (`4429`), and `256` max total sessions.
- **Close codes**: `4401` (member revoked), `4403` (slot owned by another member), `4404` (slot/session unavailable), `4408` (accept/idle timeout), `4409` (slot replaced by same member), `4413` (pending or outbound buffer overflow), `4429` (rate limit / capacity exceeded).

## Slow phone downloads

The blind SNI relay keeps a closing stream in its existing capacity limit
until the socket closes. It gives already queued ciphertext up to 120 seconds
to flush. The one-second peer close grace starts only after writable finish.
Relay shutdown still destroys outstanding sockets. Deploy this change on the
relay host to protect both the web console and Lens.

On the owning Gateway, Lens desktop reads retain their 15-second timeout while
flowing. While the consumer pauses a response, the timeout becomes 45 seconds.
The tunnel's 30-second credit stall cutoff still applies to unfinished writes.
A client that stops reading may still need to retry. No wire protocol changes
or additional grants are required.
