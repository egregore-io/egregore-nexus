# Local Operator Authentication (Zero-Config on Loopback)

On a fresh Nexus installation, local clients (Electron Lens, local CLI tools, and loopback Webconsole sessions) authenticate to the Gateway **without any manual password setup**, while keeping remote and cross-origin browser requests strictly fail-closed (`T-1108`).

## How it works

1. **Daemon-issued operator token (`nx_op_...`):**
   - `nexus-daemon` listens on the owner-private Unix socket (`$NEXUS_HOME/daemon-ipc.sock`, mode `0600`) and verifies the caller's OS UID (`SO_PEERCRED`).
   - Local operator processes (such as Electron Lens's Python host via `daemon_ipc.fetch_operator_token()`) request a short-lived `nx_op_<token>` directly from the daemon.
   - Because `SO_PEERCRED` proves local OS user ownership, no password is required.

2. **Direct API calls (Lens, local CLI, scripts):**
   - Pass the daemon-issued operator token in `X-Nexus-Operator-Token: nx_op_...` (or `Authorization: Bearer nx_op_...`) over direct loopback (`127.0.0.1` / `::1`, with no forwarded proxy headers).
   - `GET /api/login` returns `200 { name, project, principalType: "human", directLoopback: true }`.
   - All operator routes (`/api/v1/capabilities`, `/api/v1/accounts`, `/api/v1/agents/launch`, `/api/v1/dm`, etc.) accept the verified operator token.
   - Note: `x-nexus-local-ipc-token` (from `gateway.json`) is strictly reserved for internal daemon/gateway IPC and is intentionally rejected on operator API routes (`401 local IPC auth is not permitted on this route`).

3. **Loopback Webconsole / Browser session bootstrap (`POST /api/login`):**
   - A fresh browser tab on `http://127.0.0.1:<port>` does **not** auto-authenticate on credential-free `GET /api/login` (which returns `401 { "error": "not logged in", "directLoopback": true, "ownerEnrolled": false }` to block cross-origin CSRF from arbitrary browser tabs).
   - To mint a browser session cookie (`nexus_human` + `nexus_csrf`) without setting a password, `POST /api/login` on direct loopback with `X-Nexus-Operator-Token: nx_op_...` and an empty JSON body `{}` (or `{ "name": "<operator-name>" }`).
   - The Gateway verifies the operator token with `nexus-daemon`, issues `HttpOnly; SameSite=Lax` session cookies, and returns `200 { "ok": true, "csrfToken": "...", "mode": "local-operator" }`.

4. **Remote & phone access:**
   - Requests arriving over a remote socket, tunnel, or forwarded proxy headers (`directLoopback: false`) never accept `X-Nexus-Operator-Token` or passwordless bootstrap.
   - Remote devices authenticate via Owner Passkey enrollment and device pairing (`nexus device` / Lens Devices & Remote Access).
