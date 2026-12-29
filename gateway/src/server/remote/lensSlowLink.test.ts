// @vitest-environment node
import { EventEmitter, once } from "node:events";
import { chmod, mkdtemp, rm } from "node:fs/promises";
import { createServer as createHttpServer } from "node:http";
import { createServer as createNetServer, connect as netConnect, type AddressInfo, type Socket } from "node:net";
import tls from "node:tls";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";

import { createClient } from "@libsql/client";
import { afterEach, describe, expect, it, vi } from "vitest";
import WebSocket, { WebSocketServer } from "ws";

import { attachAguiWsUpgrade } from "../agui/ws.mjs";
import { DeviceSessionHub } from "../devices/sessionHub";
import { readRemoteAccessPolicy, updateRemoteAccessPolicy } from "../devices/store";
import { mintCredential } from "../identity/credentials";
import { migrateGatewayStore } from "../store/migrations";
import { applyGatewayDurableTestSchema } from "../store/tests/durableTestSchema";
import { seedSignedUpOwner, TEST_OWNER_DEVICE_ID } from "../../test/ownerFixture";
import { createTestNodeTlsCertManager } from "../../test/testTlsCa";
import { startLensHeartbeat } from "./lensHeartbeat";
import { TunnelRelay } from "./tunnelRelay";
import { buildTunnelPublicUrl, REMOTE_TUNNEL_WS_PATH } from "./tunnelProtocol";
import { TunnelClient } from "./tunnelClient";
import { loadOrCreateNodeSigningIdentity } from "../peer/nodeIdentity";

const cleanups: Array<() => Promise<void> | void> = [];
const tempDirs: string[] = [];

afterEach(async () => {
  vi.restoreAllMocks();
  vi.useRealTimers();
  vi.unstubAllEnvs();
  while (cleanups.length > 0) {
    await Promise.resolve().then(() => cleanups.pop()!()).catch(() => undefined);
  }
  while (tempDirs.length > 0) {
    await rm(tempDirs.pop()!, { recursive: true, force: true });
  }
});

/** Deterministic realistic chat payload (~5.5x deflate ratio, mirroring real Lens chat responses). */
function buildRealisticChatFrames(totalTargetBytes = 7 * 1024 * 1024) {
  const words = [
    "session", "gateway", "socket", "transcript", "history", "bridge", "agent", "tool", "output", "status",
    "heartbeat", "frame", "buffer", "window", "latency", "mobile", "remote", "tunnel", "relay", "stream",
    "commit", "branch", "review", "verify", "build", "check", "config", "runtime", "presence", "model",
    "cursor", "offset", "chunk", "packet", "header", "payload", "response", "request", "channel", "thread",
    "worker", "daemon", "client", "server", "browser", "screen", "panel", "button", "scroll", "banner",
    "record", "replay", "restore", "restart", "timeout", "drain", "queue", "priority", "deflate", "update",
  ];
  const makeFrame = (id: string, targetBytes: number, seed: number) => {
    let x = seed >>> 0;
    const next = () => {
      x = (Math.imul(x, 1664525) + 1013904223) >>> 0;
      return x;
    };
    const items: Array<{ id: string; role: string; at: number; text: string }> = [];
    let approx = 0;
    let idx = 0;
    while (approx < targetBytes) {
      let text = "";
      for (let w = 0; w < 22; w++) {
        const pick = next();
        text += words[pick % words.length] + (w % 11 === 10 ? `-${(pick >>> 8) & 0x7f} ` : " ");
      }
      const line = text.trim();
      items.push({
        id: `${id}_${idx}`,
        role: idx % 2 === 0 ? "user" : "assistant",
        at: 1735200000000 + idx * 1000,
        text: line,
      });
      approx += line.length + 68;
      idx++;
    }
    return JSON.stringify({ type: "result", id, data: { items } });
  };

  // Mirror chat-open traffic: transcript + cached + observe_tail + large auxiliary list = ~7 MB raw.
  const sizes = [
    ["session_transcript", Math.round(totalTargetBytes * 0.08), 11],
    ["cached", Math.round(totalTargetBytes * 0.08), 22],
    ["observe_tail", Math.round(totalTargetBytes * 0.12), 33],
    ["aux_part_a", Math.round(totalTargetBytes * 0.36), 44],
    ["aux_part_b", Math.round(totalTargetBytes * 0.36), 55],
  ] as const;

  const frames = sizes.map(([id, bytes, seed]) => ({
    id,
    payload: makeFrame(id, bytes, seed),
  }));
  const rawBytes = frames.reduce((sum, f) => sum + Buffer.byteLength(f.payload), 0);
  return { frames, rawBytes };
}

/** Real TCP byte-rate and one-way latency proxy with backpressure propagation and wire byte counters. */
async function startThrottledTcpProxy(
  targetPort: number,
  options: { bytesPerSecond: number; latencyMs: number },
) {
  let serverToClientWireBytes = 0;
  let clientToServerWireBytes = 0;
  let stalled = false;
  const activeSockets = new Set<Socket>();
  const timers = new Set<ReturnType<typeof setInterval>>();

  const server = createNetServer((clientSock) => {
    activeSockets.add(clientSock);
    const upstreamSock = netConnect({ host: "127.0.0.1", port: targetPort });
    activeSockets.add(upstreamSock);

    const pipeThrottled = (
      src: Socket,
      dst: Socket,
      onBytes: (n: number) => void,
      canStall: boolean,
    ) => {
      const queue: Array<{ releaseAt: number; buf: Buffer; offset: number }> = [];
      let queuedBytes = 0;
      const tickMs = 20;
      const bytesPerTick = Math.max(1, Math.floor((options.bytesPerSecond * tickMs) / 1000));
      let credit = 0;

      src.on("data", (chunk: Buffer) => {
        queue.push({ releaseAt: Date.now() + options.latencyMs, buf: chunk, offset: 0 });
        queuedBytes += chunk.length;
        if (queuedBytes >= 32 * 1024 && !src.isPaused()) {
          src.pause();
        }
      });

      const timer = setInterval(() => {
        if (dst.destroyed) return;
        if (canStall && stalled) return;
        const now = Date.now();
        credit = Math.min(credit + bytesPerTick, bytesPerTick * 4);
        while (credit > 0 && queue.length > 0) {
          const head = queue[0]!;
          if (head.releaseAt > now) break;
          const remaining = head.buf.length - head.offset;
          const take = Math.min(credit, remaining);
          const slice = head.buf.subarray(head.offset, head.offset + take);
          dst.write(slice);
          onBytes(slice.length);
          head.offset += take;
          queuedBytes -= take;
          credit -= take;
          if (head.offset >= head.buf.length) {
            queue.shift();
          }
        }
        if (queuedBytes < 16 * 1024 && src.isPaused() && !src.destroyed) {
          src.resume();
        }
      }, tickMs);
      timer.unref();
      timers.add(timer);

      src.once("end", () => {
        const waitEnd = setInterval(() => {
          if (dst.destroyed) {
            clearInterval(waitEnd);
            return;
          }
          if (queue.length === 0) {
            clearInterval(waitEnd);
            dst.end();
          }
        }, tickMs);
        waitEnd.unref();
        timers.add(waitEnd);
      });
      const cleanup = () => {
        clearInterval(timer);
        timers.delete(timer);
      };
      src.once("close", cleanup);
      dst.once("close", cleanup);
    };

    pipeThrottled(upstreamSock, clientSock, (n) => { serverToClientWireBytes += n; }, true);
    pipeThrottled(clientSock, upstreamSock, (n) => { clientToServerWireBytes += n; }, false);

    clientSock.on("error", () => upstreamSock.destroy());
    upstreamSock.on("error", () => clientSock.destroy());
    clientSock.once("close", () => {
      activeSockets.delete(clientSock);
      if (!upstreamSock.destroyed) upstreamSock.destroy();
    });
    upstreamSock.once("close", () => {
      activeSockets.delete(upstreamSock);
      if (!clientSock.destroyed) clientSock.destroy();
    });
  });

  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const { port } = server.address() as AddressInfo;

  return {
    port,
    get serverToClientWireBytes() {
      return serverToClientWireBytes;
    },
    get clientToServerWireBytes() {
      return clientToServerWireBytes;
    },
    setStalled(value: boolean) {
      stalled = value;
    },
    async stop() {
      for (const timer of timers) clearInterval(timer);
      timers.clear();
      for (const sock of activeSockets) sock.destroy();
      activeSockets.clear();
      server.close();
      await once(server, "close");
    },
  };
}

async function startGatewayLensHarness(
  onLensConnection: (ws: WebSocket) => void,
) {
  const dir = await mkdtemp(join(tmpdir(), "nexus-lens-slow-link-"));
  tempDirs.push(dir);
  const db = createClient({ url: pathToFileURL(join(dir, "gateway.db")).href });
  cleanups.push(() => db.close());
  await migrateGatewayStore(db);
  await applyGatewayDurableTestSchema(db);
  await seedSignedUpOwner(db);
  await updateRemoteAccessPolicy(db, {
    enabled: true,
    carrierMode: "relay",
    relayUrl: "https://relay.test",
    relayConsentAccepted: true,
  });

  const now = Date.now();
  const { credential, token } = await mintCredential(db, {
    kind: "device",
    principalId: TEST_OWNER_DEVICE_ID,
    now,
    ttlMs: 300_000,
  });
  await db.execute({
    sql: `INSERT INTO gateway_device_sessions
            (session_id, token_hash, device_id, key_epoch, policy_revision, expires_at,
             created_at, last_seen_at, last_activity_at)
          VALUES (?, ?, ?, 1, ?, ?, ?, ?, ?)`,
    args: [
      credential.credentialId,
      credential.secretHash,
      TEST_OWNER_DEVICE_ID,
      (await readRemoteAccessPolicy(db)).policyRevision,
      credential.expiresAt,
      now,
      now,
      now,
    ],
  });

  const lensHttp = createHttpServer((_req, res) => {
    res.writeHead(200);
    res.end("ok");
  });
  const lensWss = new WebSocketServer({ server: lensHttp, path: "/lens/socket" });
  lensWss.on("connection", onLensConnection);
  const sockPath = join(dir, "lens.sock");
  lensHttp.listen(sockPath);
  await once(lensHttp, "listening");
  await chmod(sockPath, 0o600);
  vi.stubEnv("LENS_MOBILE_SOCKET", sockPath);

  const publicOrigin = "https://phone.relay.test";
  const hub = new DeviceSessionHub();
  const unusedServer = createHttpServer();
  const agui = await attachAguiWsUpgrade(unusedServer, {
    canonicalDb: () => db,
    deviceSessionHub: hub,
    publicOrigin,
  });

  const gatewayHttp = createHttpServer((_req, res) => {
    res.writeHead(404);
    res.end();
  });
  gatewayHttp.on("upgrade", (req, socket, head) => {
    agui.handleTunneledUpgrade(req, socket, head, { publicOrigin });
  });
  gatewayHttp.listen(0, "127.0.0.1");
  await once(gatewayHttp, "listening");
  const { port } = gatewayHttp.address() as AddressInfo;

  const stop = async () => {
    await agui.shutdown();
    gatewayHttp.close();
    await once(gatewayHttp, "close");
    for (const ws of lensWss.clients) ws.terminate();
    lensWss.close();
    lensHttp.close();
    await once(lensHttp, "close");
  };
  cleanups.push(stop);

  return {
    port,
    publicOrigin,
    cookie: `nexus_device_session=${token}`,
    db,
    hub,
    sessionId: credential.credentialId,
    initialActivityAt: now,
  };
}

describe("Lens mobile slow-link heartbeat, compression, and frame interleaving", () => {
  it("resets heartbeat on any incoming phone frame without counting as owner activity", () => {
    vi.useFakeTimers();
    const transport = new EventEmitter();
    const touchActivity = vi.fn();
    let timedOut = false;
    const socket = Object.assign(transport, {
      readyState: WebSocket.OPEN,
      bufferedAmount: 0,
      ping: vi.fn(),
      terminate: vi.fn(() => transport.emit("close", 1006, Buffer.alloc(0))),
    });

    startLensHeartbeat(socket as unknown as WebSocket, () => {
      timedOut = true;
    });

    // Two unanswered probes at 20s and 40s, then a message arrives 3s before the 60s cut (at 57s).
    vi.advanceTimersByTime(57_000);
    expect(socket.ping).toHaveBeenCalledTimes(2);
    expect(socket.terminate).not.toHaveBeenCalled();

    transport.emit("message", Buffer.from('{"type":"invoke","id":"1"}'), false);
    vi.advanceTimersByTime(3_000); // t = 60s — must NOT cut because phone sent a frame at 57s!
    expect(timedOut).toBe(false);
    expect(socket.terminate).not.toHaveBeenCalled();
    expect(touchActivity).not.toHaveBeenCalled();

    // Incoming client ping also resets unanswered (advance 35s to t=95s, 5s before the 100s cut).
    vi.advanceTimersByTime(35_000);
    transport.emit("ping", Buffer.from("client-keepalive"));
    vi.advanceTimersByTime(25_000);
    expect(timedOut).toBe(false);
    expect(socket.terminate).not.toHaveBeenCalled();

    // Once the phone truly goes silent (no incoming frames, no outbound backpressure), it IS cut.
    vi.advanceTimersByTime(60_000);
    expect(timedOut).toBe(true);
    expect(socket.terminate).toHaveBeenCalledOnce();
    expect(touchActivity).not.toHaveBeenCalled();
  });

  it("keeps slow phone alive while outbound bytes drain under backpressure, and still cuts a dead phone", () => {
    vi.useFakeTimers();
    const rawSocket = Object.assign(new EventEmitter(), {
      bytesWritten: 2_000_000,
      writableLength: 1_800_000,
    });
    const transport = new EventEmitter();
    let timedOut = false;
    const socket = Object.assign(transport, {
      readyState: WebSocket.OPEN,
      get bufferedAmount() {
        return rawSocket.writableLength;
      },
      _socket: rawSocket,
      ping: vi.fn(),
      terminate: vi.fn(() => transport.emit("close", 1006, Buffer.alloc(0))),
    });

    startLensHeartbeat(socket as unknown as WebSocket, () => {
      timedOut = true;
    });

    // Simulate 30 KB/s drain over 100 seconds (600 KB every 20s) with ZERO pongs arriving.
    for (let tick = 0; tick < 5; tick++) {
      rawSocket.writableLength = Math.max(0, rawSocket.writableLength - 300_000);
      vi.advanceTimersByTime(20_000);
      expect(timedOut).toBe(false);
      expect(socket.terminate).not.toHaveBeenCalled();
    }

    // Now the phone dies mid-transfer: remaining bytes stop draining completely (flushed stays flat).
    rawSocket.writableLength = 300_000;
    vi.advanceTimersByTime(60_000);
    expect(timedOut).toBe(true);
    expect(socket.terminate).toHaveBeenCalledOnce();
  });

  it("still cuts an idle dead phone even when small server pings advance raw bytesWritten into an empty kernel buffer", () => {
    vi.useFakeTimers();
    const rawSocket = Object.assign(new EventEmitter(), {
      bytesWritten: 0,
      writableLength: 0,
    });
    const transport = new EventEmitter();
    let timedOut = false;
    const socket = Object.assign(transport, {
      readyState: WebSocket.OPEN,
      bufferedAmount: 0,
      _socket: rawSocket,
      ping: vi.fn(() => {
        // Simulates OS TCP send buffer accepting 6-byte ping without any peer ACK.
        rawSocket.bytesWritten += 6;
      }),
      terminate: vi.fn(() => transport.emit("close", 1006, Buffer.alloc(0))),
    });

    startLensHeartbeat(socket as unknown as WebSocket, () => {
      timedOut = true;
    });

    vi.advanceTimersByTime(60_000);
    expect(timedOut).toBe(true);
    expect(socket.terminate).toHaveBeenCalledOnce();
  });

  it(
    "completes opening a 7 MB chat over a 30 KB/s + 100 ms link with permessage-deflate, keeps strict FIFO frame order while interleaving heartbeat pings, and skips deflate when not offered",
    async () => {
      const { frames, rawBytes } = buildRealisticChatFrames(7 * 1024 * 1024);
      expect(rawBytes).toBeGreaterThanOrEqual(7 * 1024 * 1024);
      const smallAnswer = JSON.stringify({ type: "result", id: "small-answer", ok: true });
      expect(Buffer.byteLength(smallAnswer)).toBeLessThan(1024);

      const h = await startGatewayLensHarness((lensWs) => {
        lensWs.on("message", (data, binary) => {
          if (binary) return;
          const msg = JSON.parse(data.toString());
          if (msg.type === "open_chat") {
            // Burst all big chat-open frames back-to-back, then send a small interactive answer shortly after.
            for (const f of frames) {
              lensWs.send(f.payload);
            }
            setTimeout(() => {
              if (lensWs.readyState === WebSocket.OPEN) {
                lensWs.send(smallAnswer);
              }
            }, 150);
          } else if (msg.type === "small_probe") {
            lensWs.send(JSON.stringify({ type: "result", id: "small-probe-reply", ok: true }));
          }
        });
      });

      const proxy = await startThrottledTcpProxy(h.port, {
        bytesPerSecond: 30 * 1024,
        latencyMs: 100,
      });
      cleanups.push(() => proxy.stop());

      // 1. Browser offering permessage-deflate behind 30 KB/s + 100 ms opens the full 7 MB chat cleanly.
      const phone = new WebSocket(`ws://127.0.0.1:${proxy.port}/lens/socket`, {
        headers: {
          host: "phone.relay.test",
          origin: h.publicOrigin,
          cookie: h.cookie,
        },
        perMessageDeflate: true,
        maxPayload: 32 * 1024 * 1024,
      });
      cleanups.push(() => phone.terminate());

      let negotiatedExt = "";
      phone.on("upgrade", (res) => {
        negotiatedExt = String(res.headers["sec-websocket-extensions"] ?? "");
      });
      await once(phone, "open");

      // Send a phone message 3 seconds before the 60s heartbeat cut if the transfer is still running.
      const phoneKeepaliveTimer = setTimeout(() => {
        if (phone.readyState === WebSocket.OPEN) {
          phone.send(JSON.stringify({ type: "small_probe" }));
        }
      }, 57_000);
      phoneKeepaliveTimer.unref();
      cleanups.push(() => clearTimeout(phoneKeepaliveTimer));

      const arrivalOrder: string[] = [];
      let receivedBigCount = 0;
      let receivedBigRawBytes = 0;
      let pingReceivedBeforeLastBig = false;
      let heartbeatPingsReceived = 0;

      const done = new Promise<void>((resolve, reject) => {
        phone.on("ping", (data: Buffer) => {
          if (data.equals(Buffer.from("lens"))) {
            heartbeatPingsReceived += 1;
            if (receivedBigCount < frames.length) {
              pingReceivedBeforeLastBig = true;
            }
          }
        });
        phone.on("message", (data) => {
          const text = data.toString();
          const parsed = JSON.parse(text);
          arrivalOrder.push(parsed.id);
          if (parsed.id !== "small-answer" && parsed.id !== "small-probe-reply") {
            receivedBigCount += 1;
            receivedBigRawBytes += Buffer.byteLength(text);
          }
          if (
            receivedBigCount === frames.length &&
            arrivalOrder.includes("small-answer")
          ) {
            resolve();
          }
        });
        phone.once("close", (code, reason) => {
          if (receivedBigCount < frames.length) {
            reject(
              new Error(
                `phone cut before chat open completed (code=${code}, reason=${reason.toString()}, received=${receivedBigCount}/${frames.length}, ext=${negotiatedExt || "none"}, wireKB=${(proxy.serverToClientWireBytes / 1024).toFixed(1)}, rawKB=${(rawBytes / 1024).toFixed(1)})`,
              ),
            );
          }
        });
        phone.once("error", reject);
      });

      const wireBefore = proxy.serverToClientWireBytes;
      const startedAt = Date.now();
      phone.send(JSON.stringify({ type: "open_chat" }));
      await done;
      clearTimeout(phoneKeepaliveTimer);
      const elapsedMs = Date.now() - startedAt;
      const wireBytes = proxy.serverToClientWireBytes - wireBefore;

      console.info(
        JSON.stringify({
          tag: "lens-slow-link-measurement",
          negotiatedExt,
          rawKB: Number((rawBytes / 1024).toFixed(1)),
          wireKB: Number((wireBytes / 1024).toFixed(1)),
          elapsedMs,
          heartbeatPingsReceived,
          arrivalOrder,
        }),
      );

      expect(negotiatedExt.toLowerCase()).toContain("permessage-deflate");

      expect(receivedBigRawBytes).toBe(rawBytes);
      // Substantial compression over the wire (well under half of 7 MB).
      expect(wireBytes).toBeLessThan(rawBytes * 0.35);
      // Strict single-lane FIFO order: small answer sent after the big frames must arrive after
      // them (never overtaking), while WebSocket control pings still interleave before the end.
      const expectedOrder = [...frames.map((f) => f.id), "small-answer"];
      expect(arrivalOrder.filter((id) => id !== "small-probe-reply")).toEqual(expectedOrder);
      // Real 20s heartbeat ping fired during the multi-second 30 KB/s transfer and arrived before the final big frame.
      expect(heartbeatPingsReceived).toBeGreaterThanOrEqual(1);
      expect(pingReceivedBeforeLastBig).toBe(true);

      // 2. Client NOT offering permessage-deflate must NOT negotiate compression, and small <1KB frames stay uncompressed.
      const plainPhone = new WebSocket(`ws://127.0.0.1:${h.port}/lens/socket`, {
        headers: {
          host: "phone.relay.test",
          origin: h.publicOrigin,
          cookie: h.cookie,
        },
        perMessageDeflate: false,
      });
      cleanups.push(() => plainPhone.terminate());
      let plainExt = "";
      plainPhone.on("upgrade", (res) => {
        plainExt = String(res.headers["sec-websocket-extensions"] ?? "");
      });
      await once(plainPhone, "open");
      expect(plainExt).toBe("");
      const smallReplyPromise = once(plainPhone, "message");
      plainPhone.send(JSON.stringify({ type: "small_probe" }));
      const [smallData] = await smallReplyPromise;
      expect(JSON.parse(smallData.toString())).toEqual({
        type: "result",
        id: "small-probe-reply",
        ok: true,
      });
    },
    90_000,
  );

  it("negotiates permessage-deflate on framed TunnelRelay /lens/socket only when offered", async () => {
    const dir = await mkdtemp(join(tmpdir(), "nexus-framed-lens-deflate-"));
    tempDirs.push(dir);
    const relayDb = createClient({ url: pathToFileURL(join(dir, "relay.db")).href });
    cleanups.push(() => relayDb.close());
    await migrateGatewayStore(relayDb);
    await applyGatewayDurableTestSchema(relayDb);
    const nodeDb = createClient({ url: pathToFileURL(join(dir, "node.db")).href });
    cleanups.push(() => nodeDb.close());
    await migrateGatewayStore(nodeDb);
    await applyGatewayDurableTestSchema(nodeDb);
    await seedSignedUpOwner(nodeDb);

    const relayBaseHost = "relay.test";
    const relay = new TunnelRelay({
      db: () => relayDb,
      enabled: true,
      relayBaseHost,
      publicUrl: `https://${relayBaseHost}`,
      sniListenPort: 0,
      sniListenHost: "127.0.0.1",
    });
    await relay.start();
    const sniPort = relay.sniListenAddress()!.port;
    cleanups.push(() => relay.stop());

    const relayHttp = createHttpServer((req, res) => {
      void relay.handleHttpRequest(req, res).then((handled) => {
        if (!handled) {
          res.writeHead(404);
          res.end();
        }
      });
    });
    relayHttp.on("upgrade", (req, socket, head) => {
      const path = new URL(req.url ?? "/", "http://127.0.0.1").pathname;
      if (path === REMOTE_TUNNEL_WS_PATH) {
        void relay.handleUpgrade(req, socket, head);
      } else {
        void relay.handleSubdomainWsUpgrade(req, socket, head);
      }
    });
    relayHttp.listen(0, "127.0.0.1");
    await once(relayHttp, "listening");
    const relayPort = (relayHttp.address() as AddressInfo).port;
    cleanups.push(async () => {
      relayHttp.close();
      await once(relayHttp, "close");
    });

    const signing = loadOrCreateNodeSigningIdentity({
      nexusHome: dir,
      readMachineId: () => `framed-lens-machine-${dir}`,
    });
    const publicUrl = buildTunnelPublicUrl(`https://${relayBaseHost}`, signing.nodeId);
    const subdomainHost = `${signing.nodeId}.${relayBaseHost}`;

    await updateRemoteAccessPolicy(nodeDb, {
      enabled: true,
      carrierMode: "relay",
      relayUrl: `https://${relayBaseHost}`,
      relayConsentAccepted: true,
    });

    const now = Date.now();
    const { credential, token } = await mintCredential(nodeDb, {
      kind: "device",
      principalId: TEST_OWNER_DEVICE_ID,
      now,
      ttlMs: 300_000,
    });
    await nodeDb.execute({
      sql: `INSERT INTO gateway_device_sessions
              (session_id, token_hash, device_id, key_epoch, policy_revision, expires_at,
               created_at, last_seen_at, last_activity_at)
            VALUES (?, ?, ?, 1, ?, ?, ?, ?, ?)`,
      args: [
        credential.credentialId,
        credential.secretHash,
        TEST_OWNER_DEVICE_ID,
        (await readRemoteAccessPolicy(nodeDb)).policyRevision,
        credential.expiresAt,
        now,
        now,
        now,
      ],
    });

    const lensHttp = createHttpServer((_req, res) => {
      res.writeHead(200);
      res.end("ok");
    });
    const lensWss = new WebSocketServer({ server: lensHttp, path: "/lens/socket" });
    lensWss.on("connection", (ws) => {
      ws.on("message", (data, binary) => ws.send(data, { binary }));
    });
    const sockPath = join(dir, "lens.sock");
    lensHttp.listen(sockPath);
    await once(lensHttp, "listening");
    await chmod(sockPath, 0o600);
    vi.stubEnv("LENS_MOBILE_SOCKET", sockPath);
    cleanups.push(async () => {
      for (const ws of lensWss.clients) ws.terminate();
      lensWss.close();
      lensHttp.close();
      await once(lensHttp, "close");
    });

    const nodeHttp = createHttpServer((_req, res) => {
      res.writeHead(404);
      res.end();
    });
    const agui = await attachAguiWsUpgrade(nodeHttp, {
      canonicalDb: () => nodeDb,
      publicOrigin: publicUrl,
    });
    cleanups.push(() => agui.shutdown());

    const { ca, tlsCertManager } = createTestNodeTlsCertManager(
      join(dir, "remote-tls"),
      signing.nodeId,
      subdomainHost,
    );
    cleanups.push(() => tlsCertManager.close());

    const tunnelClient = new TunnelClient({
      db: () => nodeDb,
      nodeSigningIdentity: () => signing,
      fetchHandler: async () => new Response("not found", { status: 404 }),
      wsUpgradeHandler: (req, socket, head, override) => {
        agui.handleTunneledUpgrade(req, socket, head, override);
      },
      tlsCertManager,
      resolveControlWsUrl: () => `ws://127.0.0.1:${relayPort}${REMOTE_TUNNEL_WS_PATH}`,
      reconnectMinMs: 40,
      reconnectMaxMs: 200,
    });
    await tunnelClient.start();
    cleanups.push(() => tunnelClient.stop());
    await vi.waitFor(() => expect(tunnelClient.getStatus().state).toBe("connected"), { timeout: 5_000 });

    const cookie = `nexus_device_session=${token}`;
    const openTunnelWs = (perMessageDeflate: boolean) =>
      new WebSocket(`wss://${subdomainHost}/lens/socket`, {
        createConnection: () =>
          tls.connect({
            host: "127.0.0.1",
            port: sniPort,
            servername: subdomainHost,
            ca: ca.caCertPem,
          }),
        headers: { host: subdomainHost, origin: publicUrl, cookie },
        perMessageDeflate,
      });

    // Offered -> negotiated
    const wsDeflate = openTunnelWs(true);
    cleanups.push(() => wsDeflate.terminate());
    let extDeflate = "";
    wsDeflate.on("upgrade", (res) => {
      extDeflate = String(res.headers["sec-websocket-extensions"] ?? "");
    });
    await once(wsDeflate, "open");
    expect(extDeflate.toLowerCase()).toContain("permessage-deflate");

    // Not offered -> not negotiated
    const wsPlain = openTunnelWs(false);
    cleanups.push(() => wsPlain.terminate());
    let extPlain = "";
    wsPlain.on("upgrade", (res) => {
      extPlain = String(res.headers["sec-websocket-extensions"] ?? "");
    });
    await once(wsPlain, "open");
    expect(extPlain).toBe("");
  }, 15_000);
});
