// @vitest-environment node
import { createHash } from "node:crypto";
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import WebSocket, { WebSocketServer, type RawData } from "ws";
import { afterEach, describe, expect, it } from "vitest";

import {
  E2E_CLOSE_AUTH_FAILED,
  E2E_CLOSE_BUFFER_OVERFLOW,
  E2E_CLOSE_PAYLOAD_TOO_LARGE,
  EncryptedPeerSocket,
  PeerE2eError,
  acceptEncryptedPeerSocket,
  connectEncryptedPeerSocket,
  type BufferedRawFrame,
  type PendingInboundByteBudget,
} from "./e2e";

interface WsServerHarness {
  server: Server;
  wss: WebSocketServer;
  url: string;
  close: () => Promise<void>;
}

const activeHarnesses: WsServerHarness[] = [];

afterEach(async () => {
  while (activeHarnesses.length > 0) {
    const h = activeHarnesses.pop()!;
    await h.close().catch(() => undefined);
  }
});

async function createWsServer(
  onConnection: (ws: WebSocket) => void,
  options: { maxPayload?: number } = {},
): Promise<WsServerHarness> {
  const wss = new WebSocketServer({
    noServer: true,
    ...(options.maxPayload !== undefined ? { maxPayload: options.maxPayload } : {}),
  });
  wss.on("connection", onConnection);

  const server = createServer((_req, res) => {
    res.statusCode = 404;
    res.end();
  });
  server.on("upgrade", (req, socket, head) => {
    wss.handleUpgrade(req, socket, head, (ws) => {
      wss.emit("connection", ws, req);
    });
  });

  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", () => {
      server.removeListener("error", reject);
      resolve();
    });
  });

  const addr = server.address() as AddressInfo;
  const harness: WsServerHarness = {
    server,
    wss,
    url: `ws://127.0.0.1:${addr.port}`,
    async close() {
      for (const client of wss.clients) {
        try {
          client.terminate();
        } catch {
          /* ignore */
        }
      }
      await new Promise<void>((resolve) => wss.close(() => resolve()));
      if (server.listening) {
        await new Promise<void>((resolve) => server.close(() => resolve()));
      }
    },
  };
  activeHarnesses.push(harness);
  return harness;
}

function openClientWs(url: string): Promise<WebSocket> {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(url);
    ws.once("open", () => resolve(ws));
    ws.once("error", reject);
  });
}

function pskFromToken(token: string): Buffer {
  return createHash("sha256").update(token, "utf8").digest();
}

function nextEncryptedMessage(socket: EncryptedPeerSocket): Promise<Buffer> {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      socket.removeListener("message", onMessage);
      socket.removeListener("close", onClose);
      reject(new Error("timed out waiting for encrypted message"));
    }, 3_000);
    const onMessage = (raw: RawData) => {
      clearTimeout(timer);
      socket.removeListener("close", onClose);
      resolve(Buffer.isBuffer(raw) ? raw : Buffer.from(raw as ArrayBuffer));
    };
    const onClose = (code: number) => {
      clearTimeout(timer);
      socket.removeListener("message", onMessage);
      reject(new Error(`encrypted socket closed (code=${code})`));
    };
    socket.once("message", onMessage);
    socket.once("close", onClose);
  });
}

function waitForClose(
  target: {
    readyState: number;
    once(event: "close", listener: (code: number, reason: Buffer) => void): unknown;
  },
): Promise<{ code: number; reason: string }> {
  return new Promise((resolve, reject) => {
    if (target.readyState === WebSocket.CLOSED) {
      reject(new Error("socket already closed"));
      return;
    }
    const timer = setTimeout(() => reject(new Error("timed out waiting for close")), 3_000);
    target.once("close", (code: number, reason: Buffer) => {
      clearTimeout(timer);
      resolve({ code, reason: reason.toString("utf8") });
    });
  });
}

async function createTamperRelay(
  upstreamUrl: string,
  interceptClientToServer: (
    data: Buffer,
    isBinary: boolean,
    forwardToServer: (payload: Buffer | string, binary: boolean) => void,
  ) => void,
): Promise<{ relayUrl: string; close: () => Promise<void> }> {
  const relay = await createWsServer((clientWs) => {
    const serverWs = new WebSocket(upstreamUrl);
    const earlyClientFrames: Array<{ data: Buffer; isBinary: boolean }> = [];

    const forwardToServer = (payload: Buffer | string, binary: boolean) => {
      if (serverWs.readyState === WebSocket.OPEN) {
        serverWs.send(payload, { binary });
      }
    };

    serverWs.once("open", () => {
      for (const frame of earlyClientFrames.splice(0)) {
        interceptClientToServer(frame.data, frame.isBinary, forwardToServer);
      }
    });

    clientWs.on("message", (raw, isBinary) => {
      const buf = Buffer.isBuffer(raw)
        ? raw
        : Array.isArray(raw)
          ? Buffer.concat(raw)
          : Buffer.from(raw);
      if (serverWs.readyState !== WebSocket.OPEN) {
        earlyClientFrames.push({ data: Buffer.from(buf), isBinary });
        return;
      }
      interceptClientToServer(buf, isBinary, forwardToServer);
    });

    serverWs.on("message", (raw, isBinary) => {
      if (clientWs.readyState === WebSocket.OPEN) {
        clientWs.send(raw, { binary: isBinary });
      }
    });

    clientWs.once("close", (code, reason) => {
      if (serverWs.readyState === WebSocket.OPEN) {
        try {
          serverWs.close(code, reason.toString("utf8"));
        } catch {
          serverWs.terminate();
        }
      }
    });
    serverWs.once("close", (code, reason) => {
      if (clientWs.readyState === WebSocket.OPEN) {
        try {
          clientWs.close(code, reason.toString("utf8"));
        } catch {
          clientWs.terminate();
        }
      }
    });
  });

  return {
    relayUrl: relay.url,
    close: relay.close,
  };
}

describe("Peer E2E channel (X25519 + PSK HKDF + HMAC confirm + AES-256-GCM)", () => {
  it("completes the handshake and exchanges encrypted frames bidirectionally", async () => {
    const psk = pskFromToken("nxinv_test_happy_token_1234567890");
    const decoyPsk = pskFromToken("nxinv_decoy_token_0987654321");

    const wirePayloads: Array<{ isBinary: boolean; bytes: Buffer }> = [];
    let responderPromise: Promise<EncryptedPeerSocket> | undefined;

    const server = await createWsServer((ws) => {
      responderPromise = acceptEncryptedPeerSocket(ws, {
        candidatePsks: async () => [decoyPsk, psk],
      });
    });

    const mitm = await createTamperRelay(server.url, (data, isBinary, forward) => {
      wirePayloads.push({ isBinary, bytes: Buffer.from(data) });
      forward(data, isBinary);
    });

    const clientWs = await openClientWs(mitm.relayUrl);
    const initiator = await connectEncryptedPeerSocket(clientWs, { psk });
    const responder = await responderPromise!;

    const msgToResp = nextEncryptedMessage(responder);
    initiator.send("secret-from-milan");
    expect((await msgToResp).toString("utf8")).toBe("secret-from-milan");

    const msgToInit = nextEncryptedMessage(initiator);
    responder.send("secret-from-owner");
    expect((await msgToInit).toString("utf8")).toBe("secret-from-owner");

    // Wire frames after the 2 JSON handshake messages are binary ciphertext without plaintext.
    const encryptedWireFrames = wirePayloads.slice(2);
    expect(encryptedWireFrames.length).toBeGreaterThanOrEqual(1);
    for (const f of encryptedWireFrames) {
      expect(f.isBinary).toBe(true);
      expect(f.bytes.toString("utf8")).not.toContain("secret-from-milan");
    }

    initiator.close(1000, "done");
  });

  it("rejects mismatched PSK in both directions with 4401 and no detail", async () => {
    // Case 1: initiator has wrong PSK -> responder rejects with 4401 and empty reason.
    const server1 = await createWsServer((ws) => {
      void acceptEncryptedPeerSocket(ws, {
        candidatePsks: [pskFromToken("nxinv_expected_psk_1234567890")],
      }).catch(() => undefined);
    });
    const clientWs1 = await openClientWs(server1.url);
    const closePromise1 = waitForClose(clientWs1);
    await expect(
      connectEncryptedPeerSocket(clientWs1, {
        psk: pskFromToken("nxinv_wrong_psk_1234567890"),
      }),
    ).rejects.toBeInstanceOf(PeerE2eError);
    const closed1 = await closePromise1;
    expect(closed1.code).toBe(E2E_CLOSE_AUTH_FAILED);
    expect(closed1.reason).toBe("");

    // Case 2: responder replies with bogus e2e.confirm MAC -> initiator rejects and closes 4401.
    const server2 = await createWsServer((ws) => {
      ws.on("message", (raw) => {
        const msg = JSON.parse(String(raw)) as { t?: string };
        if (msg.t === "e2e.hello") {
          const { generateKeyPairSync, randomBytes } = require("node:crypto") as typeof import("node:crypto");
          const kp = generateKeyPairSync("x25519");
          const spki = kp.publicKey.export({ format: "der", type: "spki" });
          ws.send(
            JSON.stringify({
              t: "e2e.hello",
              v: 1,
              eph: spki.subarray(12).toString("base64url"),
              nonce: randomBytes(32).toString("base64url"),
            }),
          );
        } else if (msg.t === "e2e.confirm") {
          ws.send(
            JSON.stringify({
              t: "e2e.confirm",
              mac: Buffer.alloc(32, 0xaa).toString("base64url"),
            }),
          );
        }
      });
    });
    const clientWs2 = await openClientWs(server2.url);
    await expect(
      connectEncryptedPeerSocket(clientWs2, {
        psk: pskFromToken("nxinv_initiator_psk_1234567890"),
      }),
    ).rejects.toMatchObject({
      code: "auth_failed",
      closeCode: E2E_CLOSE_AUTH_FAILED,
    });
  });

  it("closes 4401 when ciphertext or auth tag is tampered", async () => {
    const psk = pskFromToken("nxinv_tamper_token_1234567890");
    let responderPromise: Promise<EncryptedPeerSocket> | undefined;

    const server = await createWsServer((ws) => {
      responderPromise = acceptEncryptedPeerSocket(ws, { candidatePsks: [psk] });
    });

    let handshakeMsgsSeen = 0;
    const mitm = await createTamperRelay(server.url, (data, isBinary, forward) => {
      if (!isBinary && handshakeMsgsSeen < 2) {
        handshakeMsgsSeen += 1;
        forward(data, isBinary);
        return;
      }
      const tampered = Buffer.from(data);
      const lastIdx = tampered.byteLength - 1;
      tampered[lastIdx] = (tampered[lastIdx] ?? 0) ^ 0xff; // Corrupt GCM tag byte.
      forward(tampered, true);
    });

    const clientWs = await openClientWs(mitm.relayUrl);
    const initiator = await connectEncryptedPeerSocket(clientWs, { psk });
    const responder = await responderPromise!;

    let delivered = false;
    responder.on("message", () => {
      delivered = true;
    });
    const responderClose = waitForClose(responder);
    initiator.send("do-not-deliver-tampered");

    const closed = await responderClose;
    expect(closed.code).toBe(E2E_CLOSE_AUTH_FAILED);
    expect(delivered).toBe(false);
  });

  it("closes 4401 on replayed encrypted frames", async () => {
    const psk = pskFromToken("nxinv_replay_token_1234567890");
    let responderPromise: Promise<EncryptedPeerSocket> | undefined;

    const server = await createWsServer((ws) => {
      responderPromise = acceptEncryptedPeerSocket(ws, { candidatePsks: [psk] });
    });

    let handshakeMsgsSeen = 0;
    const mitm = await createTamperRelay(server.url, (data, isBinary, forward) => {
      if (!isBinary && handshakeMsgsSeen < 2) {
        handshakeMsgsSeen += 1;
        forward(data, isBinary);
        return;
      }
      // Forward frame 0, then immediately replay the exact same frame 0 bytes.
      forward(data, true);
      forward(Buffer.from(data), true);
    });

    const clientWs = await openClientWs(mitm.relayUrl);
    const initiator = await connectEncryptedPeerSocket(clientWs, { psk });
    const responder = await responderPromise!;

    const received: string[] = [];
    responder.on("message", (raw) => {
      received.push(Buffer.isBuffer(raw) ? raw.toString("utf8") : String(raw));
    });
    const responderClose = waitForClose(responder);

    initiator.send("once-only");
    const closed = await responderClose;
    expect(closed.code).toBe(E2E_CLOSE_AUTH_FAILED);
    expect(received).toEqual(["once-only"]);
  });

  it("closes 4401 on reordered encrypted frames", async () => {
    const psk = pskFromToken("nxinv_reorder_token_1234567890");
    let responderPromise: Promise<EncryptedPeerSocket> | undefined;

    const server = await createWsServer((ws) => {
      responderPromise = acceptEncryptedPeerSocket(ws, { candidatePsks: [psk] });
    });

    let handshakeMsgsSeen = 0;
    const heldDataFrames: Buffer[] = [];
    const mitm = await createTamperRelay(server.url, (data, isBinary, forward) => {
      if (!isBinary && handshakeMsgsSeen < 2) {
        handshakeMsgsSeen += 1;
        forward(data, isBinary);
        return;
      }
      heldDataFrames.push(Buffer.from(data));
      if (heldDataFrames.length === 2) {
        // Deliver counter=1 before counter=0.
        forward(heldDataFrames[1]!, true);
        forward(heldDataFrames[0]!, true);
      }
    });

    const clientWs = await openClientWs(mitm.relayUrl);
    const initiator = await connectEncryptedPeerSocket(clientWs, { psk });
    const responder = await responderPromise!;

    const received: string[] = [];
    responder.on("message", (raw) => {
      received.push(Buffer.isBuffer(raw) ? raw.toString("utf8") : String(raw));
    });
    const responderClose = waitForClose(responder);

    initiator.send("first");
    initiator.send("second");

    const closed = await responderClose;
    expect(closed.code).toBe(E2E_CLOSE_AUTH_FAILED);
    expect(received).toEqual([]);
  });

  it("enforces maxFrameBytes before decrypting oversized frames", async () => {
    const psk = pskFromToken("nxinv_oversize_token_1234567890");
    let responderPromise: Promise<EncryptedPeerSocket> | undefined;

    const server = await createWsServer((ws) => {
      responderPromise = acceptEncryptedPeerSocket(ws, {
        candidatePsks: [psk],
        maxFrameBytes: 256,
      });
    });

    const clientWs = await openClientWs(server.url);
    const initiator = await connectEncryptedPeerSocket(clientWs, {
      psk,
      maxFrameBytes: 4096,
    });
    const responder = await responderPromise!;

    let delivered = false;
    responder.on("message", () => {
      delivered = true;
    });
    const responderClose = waitForClose(responder);

    initiator.send("x".repeat(512));
    const closed = await responderClose;
    expect(closed.code).toBe(E2E_CLOSE_PAYLOAD_TOO_LARGE);
    expect(delivered).toBe(false);
  });

  it("times out incomplete handshakes on both initiator and responder", async () => {
    // Silent server never replies to e2e.hello.
    const silentServer = await createWsServer(() => undefined);
    const initWs = await openClientWs(silentServer.url);
    await expect(
      connectEncryptedPeerSocket(initWs, {
        psk: pskFromToken("nxinv_timeout_token_1234567890"),
        handshakeTimeoutMs: 60,
      }),
    ).rejects.toMatchObject({ code: "timeout" });

    // Silent client never sends e2e.hello.
    let responderPromise: Promise<EncryptedPeerSocket> | undefined;
    const server = await createWsServer((ws) => {
      responderPromise = acceptEncryptedPeerSocket(ws, {
        candidatePsks: [pskFromToken("nxinv_timeout_token_1234567890")],
        handshakeTimeoutMs: 60,
      });
    });
    const silentClient = await openClientWs(server.url);
    await expect(responderPromise!).rejects.toMatchObject({ code: "timeout" });
    silentClient.close();
  });

  it("keeps a lifetime raw error guard until actual close after initiator and responder handshake failures", async () => {
    const psk = pskFromToken("nxinv_closing_error_token_1234567");

    // 1. Failed initiator handshake (bad e2e.confirm) -> raw error during CLOSING is absorbed, cleaned up on close.
    let serverSock: WebSocket | undefined;
    const initServer = await createWsServer((ws) => {
      serverSock = ws;
      ws.once("message", () => {
        // Reply with a malformed hello so initiator fails and calls ws.close(4401).
        ws.send(JSON.stringify({ t: "e2e.hello", v: 1, eph: "not-valid", nonce: "not-valid" }));
      });
    });
    const initWs = await openClientWs(initServer.url);
    await expect(
      connectEncryptedPeerSocket(initWs, { psk, handshakeTimeoutMs: 1_000 }),
    ).rejects.toMatchObject({ code: "auth_failed" });
    // Still CLOSING or already closed; emit an error if not yet CLOSED and verify no uncaught exception.
    if (initWs.readyState !== WebSocket.CLOSED) {
      expect(initWs.listenerCount("error")).toBeGreaterThanOrEqual(1);
      initWs.emit("error", new Error("malformed raw frame during closing"));
      await waitForClose(initWs);
    }
    expect(initWs.listenerCount("error")).toBe(0);
    serverSock?.terminate();

    // 2. Failed responder handshake (timeout) -> raw error during CLOSING is absorbed, cleaned up on close.
    let respPromise: Promise<EncryptedPeerSocket> | undefined;
    let respWs: WebSocket | undefined;
    const respServer = await createWsServer((ws) => {
      respWs = ws;
      respPromise = acceptEncryptedPeerSocket(ws, {
        candidatePsks: [psk],
        handshakeTimeoutMs: 50,
      });
    });
    const silentClient = await openClientWs(respServer.url);
    await expect(respPromise!).rejects.toMatchObject({ code: "timeout" });
    if (respWs && respWs.readyState !== WebSocket.CLOSED) {
      expect(respWs.listenerCount("error")).toBeGreaterThanOrEqual(1);
      respWs.emit("error", new Error("malformed raw frame after responder timeout"));
      await waitForClose(respWs);
    }
    expect(respWs?.listenerCount("error")).toBe(0);
    silentClient.terminate();
  });

  it("consumes prebuffered early e2e.hello frames synchronously on responder accept", async () => {
    const psk = pskFromToken("nxinv_prebuffered_hello_1234567890");
    let responderPromise: Promise<EncryptedPeerSocket> | undefined;
    const bufferedForServer: BufferedRawFrame[] = [];

    const server = await createWsServer((ws) => {
      // Wait until the initiator's e2e.hello has been captured externally, then hand off via consumePrebufferedFrames.
      const waitAndAccept = () => {
        if (bufferedForServer.length === 0) {
          setTimeout(waitAndAccept, 5);
          return;
        }
        responderPromise = acceptEncryptedPeerSocket(ws, {
          candidatePsks: [psk],
          consumePrebufferedFrames: () => bufferedForServer.splice(0),
        });
      };
      ws.once("message", (raw, isBinary) => {
        bufferedForServer.push({
          data: Buffer.isBuffer(raw) ? raw : Buffer.from(raw as ArrayBuffer),
          isBinary,
        });
      });
      waitAndAccept();
    });

    const clientWs = await openClientWs(server.url);
    const initiator = await connectEncryptedPeerSocket(clientWs, { psk });
    const responder = await responderPromise!;

    const msgPromise = nextEncryptedMessage(responder);
    initiator.send("hello-after-prebuffer");
    expect((await msgPromise).toString("utf8")).toBe("hello-after-prebuffer");
  });

  it("enforces pendingInbound byte budget and aggregate budget and closes with 1008", async () => {
    const psk = pskFromToken("nxinv_pending_bytes_12345678901");
    let responderPromise: Promise<EncryptedPeerSocket> | undefined;
    let budgetUsed = 0;
    const budget: PendingInboundByteBudget = {
      tryReserve(bytes: number) {
        if (budgetUsed + bytes > 600) return false;
        budgetUsed += bytes;
        return true;
      },
      release(bytes: number) {
        budgetUsed = Math.max(0, budgetUsed - bytes);
      },
    };

    const server = await createWsServer((ws) => {
      responderPromise = acceptEncryptedPeerSocket(ws, {
        candidatePsks: [psk],
        maxPendingInboundFrames: 64,
        maxPendingInboundBytes: 512,
        pendingByteBudget: budget,
      });
    });

    const clientWs = await openClientWs(server.url);
    const initiator = await connectEncryptedPeerSocket(clientWs, { psk });
    const responder = await responderPromise!;

    // Intentionally attach NO message listener on `responder` so frames pile up in `pendingInbound`.
    const closedPromise = waitForClose(responder);
    initiator.send("a".repeat(300));
    initiator.send("b".repeat(300));

    const closed = await closedPromise;
    expect(closed.code).toBe(E2E_CLOSE_BUFFER_OVERFLOW);
    expect(E2E_CLOSE_BUFFER_OVERFLOW).toBe(1008);
    expect(budgetUsed).toBe(0);
  });
});
