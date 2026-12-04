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
  HOST=0.0.0.0
  ```
  Bind `HOST=0.0.0.0` only on the internal Docker network; never expose port `4100` directly to the public internet.

## Traefik Routing Rule

Expose **only** `/api/v1/peer/relay` publicly, with **no** path stripping:

```text
Host(`node.egregorelabs.io`) && Path(`/api/v1/peer/relay`)
```

All admin routes (`/api/v1/relay/members`, `/api/v1/relay/status`, etc.) remain internal-only and are rejected at the Gateway edge if any `x-forwarded-*` / `forwarded` / `via` proxy headers or non-loopback sockets are present.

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
