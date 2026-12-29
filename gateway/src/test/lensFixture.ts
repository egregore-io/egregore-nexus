import { once } from "node:events";
import { chmod } from "node:fs/promises";
import { createServer, type IncomingMessage } from "node:http";
import { join } from "node:path";

import type { Client } from "@libsql/client";
import { expect, vi } from "vitest";
import WebSocket, { WebSocketServer } from "ws";

import { readRemoteAccessPolicy } from "@server/devices/store";
import { mintCredential } from "@server/identity/credentials";
import { TEST_OWNER_DEVICE_ID } from "./ownerFixture";

export const largeBundle = "void 0;\n".repeat(800_000);

/** Disposable Lens endpoint. Seed a verified owner session on the node, never on the relay. */
export async function startLensFixture(db: Client, dir: string) {
  const now = Date.now();
  const { credential, token } = await mintCredential(db, {
    kind: "device", principalId: TEST_OWNER_DEVICE_ID, now, ttlMs: 60_000,
  });
  await db.execute({
    sql: `INSERT INTO gateway_device_sessions
            (session_id, token_hash, device_id, key_epoch, policy_revision, expires_at,
             created_at, last_seen_at, last_activity_at)
          VALUES (?, ?, ?, 1, ?, ?, ?, ?, ?)`,
    args: [credential.credentialId, credential.secretHash, TEST_OWNER_DEVICE_ID,
      (await readRemoteAccessPolicy(db)).policyRevision, credential.expiresAt, now, now, now],
  });
  const requests: IncomingMessage[] = [];
  const server = createServer((req, res) => {
    requests.push(req);
    res.setHeader("content-type", "text/javascript");
    res.setHeader("set-cookie", "not_for_browser=1");
    res.end(req.url === "/lens/assets/bundle.js" ? largeBundle : req.url);
  });
  const sockets = new WebSocketServer({ server, path: "/lens/socket" });
  sockets.on("connection", (ws, req) => {
    requests.push(req);
    ws.on("message", (data, binary) => {
      if (!binary && data.toString().startsWith('{"type":"ping",')) {
        const ping = JSON.parse(data.toString());
        if (ping.replica === 1) return ws.send('{"type":"pong"}');
      }
      ws.send(data, { binary });
    });
  });
  const socket = join(dir, "lens.sock");
  server.listen(socket);
  await once(server, "listening");
  await chmod(socket, 0o600);
  vi.stubEnv("LENS_MOBILE_SOCKET", socket);
  return {
    cookie: `nexus_device_session=${token}`,
    broadcast(data: string) {
      for (const ws of sockets.clients) ws.send(data);
    },
    requests,
    async stop() {
      vi.unstubAllEnvs();
      for (const ws of sockets.clients) ws.terminate();
      sockets.close();
      server.close();
      await once(server, "close");
    },
  };
}

export async function expectLensRoundtrip(ws: WebSocket) {
  await once(ws, "open");
  const reply = once(ws, "message");
  ws.send("Lens request");
  const [data, binary] = await reply;
  expect(data.toString()).toBe("Lens request");
  expect(binary).toBe(false);
}

// Advance only intervals: exercise real client, relay and Lens sockets while
// keeping the fixture's session clock and ordinary I/O timeouts untouched.
export async function expectIdleLens(connect: () => WebSocket, dropPongs = false) {
  vi.useFakeTimers({ toFake: ["setInterval", "clearInterval"] });
  try {
    const ws = connect();
    let pings = 0;
    let healthy = true;
    ws.on("ping", (data) => {
      pings++;
      if (dropPongs && healthy) ws.pong(data);
    });
    await expectLensRoundtrip(ws);
    for (let i = 1; i <= 4; i++) {
      await vi.advanceTimersByTimeAsync(20_000);
      await vi.waitFor(() => expect(pings).toBe(i), { timeout: 500, interval: 10 });
    }
    expect(ws.readyState).toBe(WebSocket.OPEN);
    if (dropPongs) {
      healthy = false;
      for (let i = 0; i < 4; i++) {
        await vi.advanceTimersByTimeAsync(20_000);
      }
      await vi.waitFor(() => expect(ws.readyState).toBe(WebSocket.CLOSED));
    }
    return ws;
  } finally {
    vi.useRealTimers();
  }
}
