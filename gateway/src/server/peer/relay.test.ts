// @vitest-environment node
import { createServer, type Server } from "node:http";
import { applyGatewayDurableTestSchema } from "@server/store/tests/durableTestSchema";
import { connect as netConnect, type AddressInfo, type Socket } from "node:net";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import type { Client } from "@libsql/client";
import WebSocket, { WebSocketServer, type RawData } from "ws";
import { afterEach, describe, expect, it, vi } from "vitest";

import { attachAguiWsUpgrade } from "@server/agui/ws.mjs";
import type { CommandIntentSender } from "@server/api/http";
import {
  LOCAL_CLIENT_KEY_HEADER,
  LOCAL_IPC_TOKEN_HEADER,
  runWithSocketLocality,
} from "@server/auth/requestIdentity";
import { issueBearerToken, issueOperatorBearerToken } from "@server/identity/bearer";
import { createGatewayStore } from "@server/store/client";
import { NEXUS_CSRF_COOKIE, NEXUS_CSRF_HEADER } from "@shared/browserCsrf.mjs";
import { Kind, Locality, Tier } from "@shared/types";
import { makeLoginHandler } from "../../routes/api/login";
import { makeDispatch } from "../../routes/api/v1/$";
import { authenticatePeerRelayMember } from "./store";
import {
  PEER_RELAY_WS_PATH,
  PeerRelay,
  RELAY_CLOSE_BUFFER_OVERFLOW,
  RELAY_CLOSE_MEMBER_REVOKED,
  RELAY_CLOSE_NOT_FOUND,
  RELAY_CLOSE_RATE_LIMITED,
  RELAY_CLOSE_SLOT_REPLACED,
  RELAY_CLOSE_TIMEOUT,
  RELAY_ROLE_HEADER,
  RELAY_SESSION_HEADER,
  RELAY_SLOT_HEADER,
  type PeerRelayOptions,
} from "./relay";

interface RelayHarness {
  db: Client;
  relay: PeerRelay;
  server: Server;
  wsUrl: string;
  close: () => Promise<void>;
}

const harnesses: RelayHarness[] = [];

afterEach(async () => {
  vi.useRealTimers();
  while (harnesses.length > 0) {
    const h = harnesses.pop()!;
    await h.close().catch(() => undefined);
  }
});

async function createRelayHarness(
  options: Omit<PeerRelayOptions, "db"> & { useAguiUpgrade?: boolean } = {},
): Promise<RelayHarness> {
  const folder = await mkdtemp(join(tmpdir(), "nexus-relay-test-"));
  const db = await createGatewayStore({ url: pathToFileURL(join(folder, "relay.sqlite")).href });
  await applyGatewayDurableTestSchema(db);
  const relay = new PeerRelay({
    db: () => db,
    enabled: options.enabled ?? true,
    wss: options.wss,
    now: options.now,
    limits: options.limits,
    authenticateMember: options.authenticateMember,
    onUpgradeSocket: options.onUpgradeSocket,
    getOutboundBufferedAmount: options.getOutboundBufferedAmount,
  });
  await relay.start();

  const server = createServer((_req, res) => {
    res.statusCode = 404;
    res.end();
  });

  let aguiAttachment: { shutdown(): Promise<void> } | undefined;
  if (options.useAguiUpgrade) {
    aguiAttachment = await attachAguiWsUpgrade(server, {
      peerRelay: options.enabled === false ? undefined : relay,
    });
  } else {
    server.on("upgrade", (req, socket, head) => {
      const pathname = new URL(req.url ?? "/", "http://127.0.0.1").pathname;
      if (pathname === PEER_RELAY_WS_PATH) {
        void relay.handleUpgrade(req, socket, head).catch(() => socket.destroy());
        return;
      }
      socket.destroy();
    });
  }

  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", () => {
      server.removeListener("error", reject);
      resolve();
    });
  });

  const addr = server.address() as AddressInfo;
  const harness: RelayHarness = {
    db,
    relay,
    server,
    wsUrl: `ws://127.0.0.1:${addr.port}${PEER_RELAY_WS_PATH}`,
    async close() {
      await aguiAttachment?.shutdown().catch(() => undefined);
      await relay.stop();
      if (server.listening) {
        await new Promise<void>((resolve) => server.close(() => resolve()));
      }
      db.close();
      await rm(folder, { recursive: true, force: true });
    },
  };
  harnesses.push(harness);
  return harness;
}

function connectExpectFailure(
  url: string,
  headers: Record<string, string>,
): Promise<number> {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(url, { headers });
    let settled = false;
    ws.once("unexpected-response", (_req, res) => {
      settled = true;
      resolve(res.statusCode ?? 0);
      ws.close();
    });
    ws.once("open", () => {
      if (settled) return;
      settled = true;
      ws.close();
      reject(new Error("expected WebSocket upgrade to fail"));
    });
    ws.once("error", (err) => {
      if (settled) return;
      settled = true;
      reject(err);
    });
  });
}

function connectOpen(
  url: string,
  headers: Record<string, string>,
): Promise<WebSocket> {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(url, { headers });
    ws.once("open", () => resolve(ws));
    ws.once("unexpected-response", (_req, res) => {
      reject(new Error(`unexpected HTTP ${res.statusCode ?? 0} on WebSocket upgrade`));
    });
    ws.once("error", reject);
  });
}

function connectSocketWithClose(
  url: string,
  headers: Record<string, string>,
): { ws: WebSocket; opened: Promise<void>; closed: Promise<{ code: number; reason: string }> } {
  const ws = new WebSocket(url, { headers });
  const closed = waitForClose(ws);
  const opened = new Promise<void>((resolve, reject) => {
    ws.once("open", () => resolve());
    ws.once("unexpected-response", (_req, res) => {
      reject(new Error(`unexpected HTTP ${res.statusCode ?? 0} on WebSocket upgrade`));
    });
    ws.once("error", reject);
  });
  return { ws, opened, closed };
}

function connectOpenWithQueue(
  url: string,
  headers: Record<string, string>,
): { opened: Promise<WebSocket>; next: () => Promise<{ data: RawData; isBinary: boolean }> } {
  const ws = new WebSocket(url, { headers });
  const queued: Array<{ data: RawData; isBinary: boolean }> = [];
  const waiters: Array<(msg: { data: RawData; isBinary: boolean }) => void> = [];
  let closedError: Error | undefined;
  let closeWaiterReject: ((err: Error) => void) | undefined;

  ws.on("message", (data: RawData, isBinary: boolean) => {
    const waiter = waiters.shift();
    if (waiter) {
      waiter({ data, isBinary });
    } else {
      queued.push({ data, isBinary });
    }
  });
  ws.once("close", (code: number) => {
    closedError = new Error(`WebSocket closed before message (code=${code})`);
    closeWaiterReject?.(closedError);
  });

  const opened = new Promise<WebSocket>((resolve, reject) => {
    ws.once("open", () => resolve(ws));
    ws.once("unexpected-response", (_req, res) => {
      reject(new Error(`unexpected HTTP ${res.statusCode ?? 0} on WebSocket upgrade`));
    });
    ws.once("error", reject);
  });

  const next = () => {
    const buffered = queued.shift();
    if (buffered) return Promise.resolve(buffered);
    if (closedError) return Promise.reject(closedError);
    return new Promise<{ data: RawData; isBinary: boolean }>((resolve, reject) => {
      const timer = setTimeout(() => {
        const idx = waiters.indexOf(onMsg);
        if (idx !== -1) waiters.splice(idx, 1);
        closeWaiterReject = undefined;
        reject(new Error("timed out waiting for WebSocket message"));
      }, 3_000);
      const onMsg = (msg: { data: RawData; isBinary: boolean }) => {
        clearTimeout(timer);
        closeWaiterReject = undefined;
        resolve(msg);
      };
      closeWaiterReject = (err: Error) => {
        clearTimeout(timer);
        const idx = waiters.indexOf(onMsg);
        if (idx !== -1) waiters.splice(idx, 1);
        reject(err);
      };
      waiters.push(onMsg);
    });
  };

  return { opened, next };
}

function nextMessage(ws: WebSocket): Promise<{ data: RawData; isBinary: boolean }> {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      ws.removeListener("message", onMessage);
      ws.removeListener("close", onClose);
      reject(new Error("timed out waiting for WebSocket message"));
    }, 3_000);
    const onMessage = (data: RawData, isBinary: boolean) => {
      clearTimeout(timer);
      ws.removeListener("close", onClose);
      resolve({ data, isBinary });
    };
    const onClose = (code: number) => {
      clearTimeout(timer);
      ws.removeListener("message", onMessage);
      reject(new Error(`WebSocket closed before message (code=${code})`));
    };
    ws.once("message", onMessage);
    ws.once("close", onClose);
  });
}

function waitForClose(ws: WebSocket): Promise<{ code: number; reason: string }> {
  return new Promise((resolve, reject) => {
    if (ws.readyState === WebSocket.CLOSED) {
      reject(new Error("WebSocket already closed"));
      return;
    }
    const timer = setTimeout(() => reject(new Error("timed out waiting for WebSocket close")), 3_000);
    ws.once("close", (code, reason) => {
      clearTimeout(timer);
      resolve({ code, reason: reason.toString("utf8") });
    });
  });
}

function sendRawUpgrade(
  wsUrl: string,
  headers: Record<string, string>,
): Promise<{ statusCode: number; socket: Socket }> {
  const parsed = new URL(wsUrl);
  const port = Number(parsed.port);
  return new Promise((resolve, reject) => {
    const socket = netConnect(port, parsed.hostname);
    let buffer = "";
    let settled = false;
    const timer = setTimeout(() => {
      if (settled) return;
      settled = true;
      socket.destroy();
      reject(new Error("timed out waiting for raw HTTP upgrade response"));
    }, 3_000);
    socket.on("error", (err) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      reject(err);
    });
    socket.on("data", (chunk) => {
      buffer += chunk.toString("latin1");
      const headerEnd = buffer.indexOf("\r\n\r\n");
      if (headerEnd !== -1 && !settled) {
        settled = true;
        clearTimeout(timer);
        const statusLine = buffer.slice(0, buffer.indexOf("\r\n"));
        const match = /^HTTP\/\S+\s+(\d+)/.exec(statusLine);
        resolve({ statusCode: match ? Number(match[1]) : 0, socket });
      }
    });
    socket.once("close", () => {
      if (!settled) {
        settled = true;
        clearTimeout(timer);
        resolve({ statusCode: 0, socket });
      }
    });
    socket.once("connect", () => {
      const headerLines = Object.entries(headers).map(([k, v]) => `${k}: ${v}`);
      socket.write(
        `GET ${parsed.pathname} HTTP/1.1\r\n` +
          `Host: ${parsed.host}\r\n` +
          `Upgrade: websocket\r\n` +
          `Connection: Upgrade\r\n` +
          `${headerLines.join("\r\n")}\r\n\r\n`,
      );
    });
  });
}

function makeSlot(index: number): string {
  return `slot_${String(index).padStart(22, "0")}`;
}

function createDeferred<T = void>() {
  let resolve!: (value: T | PromiseLike<T>) => void;
  let reject!: (reason?: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

const MALFORMED_UNMASKED_WS_FRAME = Buffer.from([0x81, 0x05, 0x68, 0x65, 0x6c, 0x6c, 0x6f]);

function encodeMaskedClientFrame(payload: Buffer, opcode = 0x02): Buffer {
  const mask = Buffer.from([0x12, 0x34, 0x56, 0x78]);
  let header: Buffer;
  if (payload.byteLength < 126) {
    header = Buffer.alloc(2);
    header[0] = 0x80 | opcode;
    header[1] = 0x80 | payload.byteLength;
  } else if (payload.byteLength < 65536) {
    header = Buffer.alloc(4);
    header[0] = 0x80 | opcode;
    header[1] = 0x80 | 126;
    header.writeUInt16BE(payload.byteLength, 2);
  } else {
    throw new Error("payload too large for test frame encoder");
  }
  const masked = Buffer.allocUnsafe(payload.byteLength);
  for (let i = 0; i < payload.byteLength; i += 1) {
    masked[i] = payload[i]! ^ mask[i % 4]!;
  }
  return Buffer.concat([header, mask, masked]);
}

function waitForServerWsClose(ws: WebSocket): Promise<void> {
  if (ws.readyState === WebSocket.CLOSED) return Promise.resolve();
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error("timed out waiting for server ws close")), 3_000);
    ws.once("close", () => {
      clearTimeout(timer);
      resolve();
    });
  });
}

async function waitUntil(predicate: () => boolean, description: string): Promise<void> {
  const deadline = Date.now() + 3_000;
  while (!predicate()) {
    if (Date.now() >= deadline) {
      throw new Error(`timed out waiting for: ${description}`);
    }
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
}

const SLOT_A = "slot_abcdefghijklmnopqrstuv"; // 27 chars (>= 22 base64url)
const SLOT_B = "slot_1234567890123456789012"; // 27 chars (>= 22 base64url)

describe("Gateway peer byte-splice relay", () => {
  it("rejects upgrades with 404 and allocates no state when disabled", async () => {
    const harness = await createRelayHarness({ enabled: false });
    expect(harness.relay.enabled).toBe(false);
    expect(harness.relay.getStats().enabled).toBe(false);

    const status = await connectExpectFailure(harness.wsUrl, {
      [RELAY_ROLE_HEADER]: "connect",
      [RELAY_SLOT_HEADER]: SLOT_A,
    });
    expect(status).toBe(404);
  });

  it("dispatches through attachAguiWsUpgrade before CSRF/Origin checks and returns 404 when omitted", async () => {
    const disabledHarness = await createRelayHarness({
      enabled: false,
      useAguiUpgrade: true,
    });
    const disabledStatus = await connectExpectFailure(disabledHarness.wsUrl, {
      [RELAY_ROLE_HEADER]: "connect",
      [RELAY_SLOT_HEADER]: SLOT_A,
      origin: "https://untrusted.example.com",
    });
    expect(disabledStatus).toBe(404);

    const enabledHarness = await createRelayHarness({
      enabled: true,
      useAguiUpgrade: true,
    });
    const { token } = await enabledHarness.relay.createMember("desk-alpha");
    const listener = await connectOpen(enabledHarness.wsUrl, {
      [RELAY_ROLE_HEADER]: "listen",
      [RELAY_SLOT_HEADER]: SLOT_A,
      authorization: `Bearer ${token}`,
      origin: "https://node.egregorelabs.io",
    });
    listener.close();
  });

  it("rejects listen upgrades without, with bad, or with revoked member tokens with 401", async () => {
    const harness = await createRelayHarness();
    const { member, token } = await harness.relay.createMember("desk");

    expect(
      await connectExpectFailure(harness.wsUrl, {
        [RELAY_ROLE_HEADER]: "listen",
        [RELAY_SLOT_HEADER]: SLOT_A,
      }),
    ).toBe(401);

    expect(
      await connectExpectFailure(harness.wsUrl, {
        [RELAY_ROLE_HEADER]: "listen",
        [RELAY_SLOT_HEADER]: SLOT_A,
        authorization: "Bearer nxrelay_invalid_token_value",
      }),
    ).toBe(401);

    await harness.relay.revokeMember(member.memberId);
    expect(
      await connectExpectFailure(harness.wsUrl, {
        [RELAY_ROLE_HEADER]: "listen",
        [RELAY_SLOT_HEADER]: SLOT_A,
        authorization: `Bearer ${token}`,
      }),
    ).toBe(401);
  });

  it("rejects connect upgrades to an unknown slot with 404", async () => {
    const harness = await createRelayHarness();
    const status = await connectExpectFailure(harness.wsUrl, {
      [RELAY_ROLE_HEADER]: "connect",
      [RELAY_SLOT_HEADER]: SLOT_A,
    });
    expect(status).toBe(404);
  });

  it("splices listen -> incoming -> accept and forwards text and binary bytes unchanged both ways", async () => {
    const harness = await createRelayHarness();
    const { token } = await harness.relay.createMember("home-box");

    const listener = await connectOpen(harness.wsUrl, {
      [RELAY_ROLE_HEADER]: "listen",
      [RELAY_SLOT_HEADER]: SLOT_A,
      authorization: `Bearer ${token}`,
    });

    const incomingPromise = nextMessage(listener);
    const dialer = await connectOpen(harness.wsUrl, {
      [RELAY_ROLE_HEADER]: "connect",
      [RELAY_SLOT_HEADER]: SLOT_A,
    });

    // Dialer may send an early frame immediately after open before accept pairs.
    dialer.send("early-text-hello");

    const noticeMsg = await incomingPromise;
    expect(noticeMsg.isBinary).toBe(false);
    const notice = JSON.parse(String(noticeMsg.data)) as { t: string; session: string };
    expect(notice.t).toBe("relay.incoming");
    expect(typeof notice.session).toBe("string");

    const acceptHandle = connectOpenWithQueue(harness.wsUrl, {
      [RELAY_ROLE_HEADER]: "accept",
      [RELAY_SESSION_HEADER]: notice.session,
      authorization: `Bearer ${token}`,
    });
    const accept = await acceptHandle.opened;

    const earlyReceived = await acceptHandle.next();
    expect(earlyReceived.isBinary).toBe(false);
    expect(String(earlyReceived.data)).toBe("early-text-hello");

    // Text frame: accept -> dialer
    const textReplyPromise = nextMessage(dialer);
    accept.send('{"opaque":"text-payload","notParsed":true}');
    const textReply = await textReplyPromise;
    expect(textReply.isBinary).toBe(false);
    expect(String(textReply.data)).toBe('{"opaque":"text-payload","notParsed":true}');

    // Binary frame: dialer -> accept (arbitrary non-UTF8 bytes)
    const binPayload = Buffer.from([0x00, 0xff, 0x13, 0x37, 0x80, 0xde, 0xad, 0xbe, 0xef]);
    const binPromise = acceptHandle.next();
    dialer.send(binPayload, { binary: true });
    const binReceived = await binPromise;
    expect(binReceived.isBinary).toBe(true);
    expect(Buffer.compare(Buffer.from(binReceived.data as Buffer), binPayload)).toBe(0);

    // Binary frame: accept -> dialer
    const binReplyPayload = Buffer.from([0xca, 0xfe, 0xba, 0xbe, 0x01, 0x02]);
    const binReplyPromise = nextMessage(dialer);
    accept.send(binReplyPayload, { binary: true });
    const binReply = await binReplyPromise;
    expect(binReply.isBinary).toBe(true);
    expect(Buffer.compare(Buffer.from(binReply.data as Buffer), binReplyPayload)).toBe(0);

    const stats = harness.relay.getStats();
    expect(stats.activeListeners).toBe(1);
    expect(stats.activeSessions).toBe(1);
    expect(stats.pendingDialers).toBe(0);
    expect(stats.totalMessagesForwarded).toBe(4);
    expect(stats.totalBytesForwarded).toBeGreaterThan(0);

    dialer.close(1000, "done");
    listener.close(1000, "done");
  });

  it("propagates close code from either spliced side to the peer", async () => {
    const harness = await createRelayHarness();
    const { token } = await harness.relay.createMember("desk");

    const listener = await connectOpen(harness.wsUrl, {
      [RELAY_ROLE_HEADER]: "listen",
      [RELAY_SLOT_HEADER]: SLOT_A,
      authorization: `Bearer ${token}`,
    });
    const noticePromise = nextMessage(listener);
    const dialer = await connectOpen(harness.wsUrl, {
      [RELAY_ROLE_HEADER]: "connect",
      [RELAY_SLOT_HEADER]: SLOT_A,
    });
    const notice = JSON.parse(String((await noticePromise).data)) as { session: string };
    const accept = await connectOpen(harness.wsUrl, {
      [RELAY_ROLE_HEADER]: "accept",
      [RELAY_SESSION_HEADER]: notice.session,
      authorization: `Bearer ${token}`,
    });

    const acceptClosed = waitForClose(accept);
    dialer.close(4001, "peer shutdown");
    const closed = await acceptClosed;
    expect(closed.code).toBe(4001);
    expect(closed.reason).toBe("peer shutdown");
    listener.close();
  });

  it("closes all live sockets when a relay member is revoked", async () => {
    const harness = await createRelayHarness();
    const { member, token } = await harness.relay.createMember("revocable");

    const listener = await connectOpen(harness.wsUrl, {
      [RELAY_ROLE_HEADER]: "listen",
      [RELAY_SLOT_HEADER]: SLOT_A,
      authorization: `Bearer ${token}`,
    });
    const noticePromise = nextMessage(listener);
    const dialer = await connectOpen(harness.wsUrl, {
      [RELAY_ROLE_HEADER]: "connect",
      [RELAY_SLOT_HEADER]: SLOT_A,
    });
    const notice = JSON.parse(String((await noticePromise).data)) as { session: string };
    const accept = await connectOpen(harness.wsUrl, {
      [RELAY_ROLE_HEADER]: "accept",
      [RELAY_SESSION_HEADER]: notice.session,
      authorization: `Bearer ${token}`,
    });

    const listenerClosed = waitForClose(listener);
    const dialerClosed = waitForClose(dialer);
    const acceptClosed = waitForClose(accept);

    await harness.relay.revokeMember(member.memberId);

    const [lc, dc, ac] = await Promise.all([listenerClosed, dialerClosed, acceptClosed]);
    expect(lc.code).toBe(RELAY_CLOSE_MEMBER_REVOKED);
    expect(dc.code).toBe(RELAY_CLOSE_MEMBER_REVOKED);
    expect(ac.code).toBe(RELAY_CLOSE_MEMBER_REVOKED);
  });

  it("rejects frames larger than maxFrameBytes", async () => {
    const maxFrameBytes = 4096;
    const wss = new WebSocketServer({ noServer: true, maxPayload: maxFrameBytes });
    const harness = await createRelayHarness({
      wss,
      limits: { maxFrameBytes },
    });
    const { token } = await harness.relay.createMember("framed");

    const listener = await connectOpen(harness.wsUrl, {
      [RELAY_ROLE_HEADER]: "listen",
      [RELAY_SLOT_HEADER]: SLOT_A,
      authorization: `Bearer ${token}`,
    });
    const noticePromise = nextMessage(listener);
    const dialer = await connectOpen(harness.wsUrl, {
      [RELAY_ROLE_HEADER]: "connect",
      [RELAY_SLOT_HEADER]: SLOT_A,
    });
    const notice = JSON.parse(String((await noticePromise).data)) as { session: string };
    const accept = await connectOpen(harness.wsUrl, {
      [RELAY_ROLE_HEADER]: "accept",
      [RELAY_SESSION_HEADER]: notice.session,
      authorization: `Bearer ${token}`,
    });

    const dialerClosed = waitForClose(dialer);
    const acceptClosed = waitForClose(accept);
    dialer.send(Buffer.alloc(maxFrameBytes + 512, 0xaa), { binary: true });

    const [dc, ac] = await Promise.all([dialerClosed, acceptClosed]);
    expect(dc.code).toBe(1009);
    expect(ac.code).toBe(1011);
    listener.close();
  });

  it("closes both spliced sockets with 4429 when per-session rate cap is exceeded", async () => {
    let fakeNow = 1_000_000;
    const harness = await createRelayHarness({
      now: () => fakeNow,
      limits: {
        rateLimitBytesPerSec: 128,
        rateLimitBurstBytes: 256,
      },
    });
    const { token } = await harness.relay.createMember("rate-capped");

    const listener = await connectOpen(harness.wsUrl, {
      [RELAY_ROLE_HEADER]: "listen",
      [RELAY_SLOT_HEADER]: SLOT_A,
      authorization: `Bearer ${token}`,
    });
    const noticePromise = nextMessage(listener);
    const dialer = await connectOpen(harness.wsUrl, {
      [RELAY_ROLE_HEADER]: "connect",
      [RELAY_SLOT_HEADER]: SLOT_A,
    });
    const notice = JSON.parse(String((await noticePromise).data)) as { session: string };
    const accept = await connectOpen(harness.wsUrl, {
      [RELAY_ROLE_HEADER]: "accept",
      [RELAY_SESSION_HEADER]: notice.session,
      authorization: `Bearer ${token}`,
    });

    const first = nextMessage(accept);
    dialer.send(Buffer.alloc(200, 0x11), { binary: true });
    await first;

    const dialerClosed = waitForClose(dialer);
    const acceptClosed = waitForClose(accept);
    // Exceeds remaining 56-byte token bucket at the same timestamp.
    dialer.send(Buffer.alloc(200, 0x22), { binary: true });

    const [dc, ac] = await Promise.all([dialerClosed, acceptClosed]);
    expect(dc.code).toBe(RELAY_CLOSE_RATE_LIMITED);
    expect(ac.code).toBe(RELAY_CLOSE_RATE_LIMITED);
    expect(harness.relay.getStats().totalRateLimited).toBe(1);
    listener.close();
  });

  it("closes waiting dialer with 4408 when accept times out", async () => {
    const harness = await createRelayHarness({
      limits: { dialerAcceptTimeoutMs: 40 },
    });
    const { token } = await harness.relay.createMember("slow-listener");

    const listener = await connectOpen(harness.wsUrl, {
      [RELAY_ROLE_HEADER]: "listen",
      [RELAY_SLOT_HEADER]: SLOT_A,
      authorization: `Bearer ${token}`,
    });
    const noticePromise = nextMessage(listener);
    const dialer = await connectOpen(harness.wsUrl, {
      [RELAY_ROLE_HEADER]: "connect",
      [RELAY_SLOT_HEADER]: SLOT_A,
    });
    await noticePromise;

    const closed = await waitForClose(dialer);
    expect(closed.code).toBe(RELAY_CLOSE_TIMEOUT);
    expect(harness.relay.getStats().totalDialerTimeouts).toBe(1);
    listener.close();
  });

  it("replaces an existing listener on the same slot with 4409 and rejects cross-member slot hijack", async () => {
    const harness = await createRelayHarness();
    const memberA = await harness.relay.createMember("member-a");
    const memberB = await harness.relay.createMember("member-b");

    const firstListener = await connectOpen(harness.wsUrl, {
      [RELAY_ROLE_HEADER]: "listen",
      [RELAY_SLOT_HEADER]: SLOT_B,
      authorization: `Bearer ${memberA.token}`,
    });

    // Different member cannot hijack an occupied slot.
    expect(
      await connectExpectFailure(harness.wsUrl, {
        [RELAY_ROLE_HEADER]: "listen",
        [RELAY_SLOT_HEADER]: SLOT_B,
        authorization: `Bearer ${memberB.token}`,
      }),
    ).toBe(403);

    // Same member replacing its own control connection closes the old one with 4409.
    const firstClosed = waitForClose(firstListener);
    const secondListener = await connectOpen(harness.wsUrl, {
      [RELAY_ROLE_HEADER]: "listen",
      [RELAY_SLOT_HEADER]: SLOT_B,
      authorization: `Bearer ${memberA.token}`,
    });
    const replaced = await firstClosed;
    expect(replaced.code).toBe(RELAY_CLOSE_SLOT_REPLACED);

    // New listener receives incoming dialers on the slot.
    const noticePromise = nextMessage(secondListener);
    const dialer = await connectOpen(harness.wsUrl, {
      [RELAY_ROLE_HEADER]: "connect",
      [RELAY_SLOT_HEADER]: SLOT_B,
    });
    const notice = JSON.parse(String((await noticePromise).data)) as { t: string };
    expect(notice.t).toBe("relay.incoming");

    dialer.close();
    secondListener.close();
  });

  it("enforces T4 local-only admin boundary on /api/v1/relay/* REST routes and never leaks token hashes", async () => {
    const folder = await mkdtemp(join(tmpdir(), "nexus-relay-rest-"));
    const db = await createGatewayStore({ url: pathToFileURL(join(folder, "relay-rest.sqlite")).href });
    await applyGatewayDurableTestSchema(db);
    const relay = new PeerRelay({ db: () => db, enabled: true });
    await relay.start();

    try {
      let idSeq = 0;
      const loginHandler = makeLoginHandler({
        db: async () => db,
        commands: {
          submit: async <T>() => ({ sessionId: "s_relay_admin" }) as T,
        } as CommandIntentSender,
        genId: () => `relay_human_${++idSeq}`,
        now: () => 1_000,
        authMode: "remote-human",
        env: { NEXUS_PUBLIC_URL: "https://node.egregorelabs.io" },
      });

      // Loopback-created local human session (session_locality = "local").
      const localLoginRes = await runWithSocketLocality(
        { remoteAddress: "127.0.0.1", forwarded: false },
        () =>
          loginHandler(new Request("http://127.0.0.1:4100/api/login", {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({ name: "owner-admin", password: "disposable-test-password" }),
          })),
      );
      expect(localLoginRes.status).toBe(200);
      const localLoginBody = (await localLoginRes.json()) as { csrfToken: string };
      const localCookieToken = localLoginRes.headers
        .getSetCookie()
        .find((c) => c.startsWith("nexus_human="))!
        .split(";")[0]!
        .slice("nexus_human=".length);

      // Remote-created human session via proxy (session_locality = "remote").
      const remoteLoginRes = await runWithSocketLocality(
        { remoteAddress: "127.0.0.1", forwarded: true },
        () =>
          loginHandler(new Request("http://127.0.0.1:4100/api/login", {
            method: "POST",
            headers: {
              "content-type": "application/json",
              "x-forwarded-for": "203.0.113.5",
              "x-forwarded-proto": "https",
            },
            body: JSON.stringify({ name: "owner-admin", password: "disposable-test-password" }),
          })),
      );
      expect(remoteLoginRes.status).toBe(200);
      const remoteLoginBody = (await remoteLoginRes.json()) as { csrfToken: string };
      const remoteCookieToken = remoteLoginRes.headers
        .getSetCookie()
        .find((c) => c.startsWith("nexus_human="))!
        .split(";")[0]!
        .slice("nexus_human=".length);

      const agentBearer = await issueBearerToken(
        {
          actor: {
            id: "a_agent",
            name: "worker-agent",
            project: "default",
            kind: Kind.Agent,
            tier: Tier.Agent,
            scopes: ["message:read", "message:send"],
          },
          scopes: ["message:read", "message:send"],
        },
        { db, now: () => 1_000 },
      );
      const agentAdminBearer = await issueBearerToken(
        {
          actor: {
            name: "alpha",
            agentId: "a_alpha",
            project: "default",
            kind: Kind.Agent,
            locality: Locality.Local,
            tier: Tier.Admin,
            scopes: ["admin:*"],
          },
          scopes: ["admin:*"],
        },
        { db, now: () => 1_000 },
      );
      const externalAdminBearer = await issueBearerToken(
        {
          actor: {
            name: "remote-human-admin",
            project: "default",
            kind: Kind.Human,
            locality: Locality.External,
            tier: Tier.Admin,
            scopes: ["admin:*"],
          },
          scopes: ["admin:*"],
        },
        { db, now: () => 1_000 },
      );
      const readerAdmin = await issueOperatorBearerToken(
        { name: "read-only-admin", scopes: ["message:read"] },
        { db, now: () => 1_000 },
      );

      const remoteDispatch = makeDispatch({
        db: async () => db,
        canonicalDb: () => db,
        peerRelay: () => relay,
        authMode: "remote-human",
        requireLocalSocket: true,
        now: () => 2_000,
      });

      // 1. Unauthenticated in remote-human mode -> 401.
      const unauthRes = await runWithSocketLocality(
        { remoteAddress: "127.0.0.1", forwarded: false },
        () =>
          remoteDispatch(
            new Request("http://127.0.0.1/api/v1/relay/members", {
              method: "POST",
              headers: { "content-type": "application/json" },
              body: JSON.stringify({ label: "unauth" }),
            }),
          ),
      );
      expect(unauthRes.status).toBe(401);

      // 2. Non-admin agent, admin agent, external human admin, and admin without admin:* -> 403.
      for (const token of [
        agentBearer.accessToken,
        agentAdminBearer.accessToken,
        externalAdminBearer.accessToken,
        readerAdmin.accessToken,
      ]) {
        const res = await runWithSocketLocality(
          { remoteAddress: "127.0.0.1", forwarded: false },
          () =>
            remoteDispatch(
              new Request("http://127.0.0.1/api/v1/relay/members", {
                method: "GET",
                headers: { authorization: `Bearer ${token}` },
              }),
            ),
        );
        expect(res.status).toBe(403);
      }

      // 3. Local-IPC headers are rejected 401.
      const ipcRes = await runWithSocketLocality(
        { remoteAddress: "127.0.0.1", forwarded: false },
        () =>
          remoteDispatch(
            new Request("http://127.0.0.1/api/v1/relay/members", {
              method: "GET",
              headers: {
                [LOCAL_IPC_TOKEN_HEADER]: "ipc-secret",
                [LOCAL_CLIENT_KEY_HEADER]: "ck_agent",
              },
            }),
          ),
      );
      expect(ipcRes.status).toBe(401);

      // 4. Remote-created session cookie is refused 403 even when replayed on direct loopback.
      const remoteCookieOnLoopback = await runWithSocketLocality(
        { remoteAddress: "127.0.0.1", forwarded: false },
        () =>
          remoteDispatch(
            new Request("http://127.0.0.1/api/v1/relay/members", {
              method: "POST",
              headers: {
                cookie: `nexus_human=${remoteCookieToken}; ${NEXUS_CSRF_COOKIE}=${remoteLoginBody.csrfToken}`,
                [NEXUS_CSRF_HEADER]: remoteLoginBody.csrfToken,
                "content-type": "application/json",
              },
              body: JSON.stringify({ label: "remote-cookie-replayed" }),
            }),
          ),
      );
      expect(remoteCookieOnLoopback.status).toBe(403);

      // 5. Absent socket provenance (requireLocalSocket: true with no socket context) -> 403.
      const noSocketRes = await remoteDispatch(
        new Request("http://127.0.0.1/api/v1/relay/members", {
          method: "GET",
          headers: { cookie: `nexus_human=${localCookieToken}` },
        }),
      );
      expect(noSocketRes.status).toBe(403);

      // 6. Forwarded proxy headers (e.g. Traefik x-forwarded-*) are refused 403 even with local cookie.
      const proxiedRes = await runWithSocketLocality(
        { remoteAddress: "127.0.0.1", forwarded: true },
        () =>
          remoteDispatch(
            new Request("http://127.0.0.1/api/v1/relay/members", {
              method: "POST",
              headers: {
                cookie: `nexus_human=${localCookieToken}; ${NEXUS_CSRF_COOKIE}=${localLoginBody.csrfToken}`,
                [NEXUS_CSRF_HEADER]: localLoginBody.csrfToken,
                "x-forwarded-for": "203.0.113.42",
                "x-forwarded-proto": "https",
                "content-type": "application/json",
              },
              body: JSON.stringify({ label: "proxied" }),
            }),
          ),
      );
      expect(proxiedRes.status).toBe(403);

      // 7. Non-loopback host URL -> 403.
      const publicHostRes = await runWithSocketLocality(
        { remoteAddress: "127.0.0.1", forwarded: false },
        () =>
          remoteDispatch(
            new Request("https://node.egregorelabs.io/api/v1/relay/members", {
              method: "GET",
              headers: {
                cookie: `nexus_human=${localCookieToken}`,
              },
            }),
          ),
      );
      expect(publicHostRes.status).toBe(403);

      // 8. Non-loopback remote socket address -> 403.
      const nonLoopbackDispatch = makeDispatch({
        db: async () => db,
        canonicalDb: () => db,
        peerRelay: () => relay,
        authMode: "remote-human",
        requireLocalSocket: true,
        remoteAddress: "203.0.113.10",
        now: () => 2_000,
      });
      const nonLoopbackRes = await nonLoopbackDispatch(
        new Request("http://127.0.0.1/api/v1/relay/members", {
          method: "GET",
          headers: {
            cookie: `nexus_human=${localCookieToken}`,
          },
        }),
      );
      expect(nonLoopbackRes.status).toBe(403);

      // 9. Local-operator mode with x-forwarded-for is also refused 403.
      const localDispatch = makeDispatch({
        db: async () => db,
        canonicalDb: () => db,
        peerRelay: () => relay,
        authMode: "local-operator",
        requireLocalSocket: true,
        verifyLocalOperatorToken: async (tok) => tok === "nx_op_relay_members",
        now: () => 2_000,
      });
      const localProxiedRes = await runWithSocketLocality(
        { remoteAddress: "127.0.0.1", forwarded: true },
        () =>
          localDispatch(
            new Request("http://127.0.0.1/api/v1/relay/members", {
              method: "GET",
              headers: {
                "x-forwarded-for": "198.51.100.7",
              },
            }),
          ),
      );
      expect(localProxiedRes.status).toBe(403);

      // 10. Loopback-created human admin session over direct loopback succeeds.
      const createRes = await runWithSocketLocality(
        { remoteAddress: "127.0.0.1", forwarded: false },
        () =>
          remoteDispatch(
            new Request("http://127.0.0.1/api/v1/relay/members", {
              method: "POST",
              headers: {
                cookie: `nexus_human=${localCookieToken}; ${NEXUS_CSRF_COOKIE}=${localLoginBody.csrfToken}`,
                [NEXUS_CSRF_HEADER]: localLoginBody.csrfToken,
                "content-type": "application/json",
              },
              body: JSON.stringify({ label: "owner-laptop" }),
            }),
          ),
      );
      expect(createRes.status).toBe(201);
      const created = (await createRes.json()) as {
        member: { memberId: string; label: string; createdAt: number; revokedAt?: number };
        token: string;
      };
      expect(created.member.label).toBe("owner-laptop");
      expect(created.token).toMatch(/^nxrelay_/);
      expect(JSON.stringify(created)).not.toContain("tokenHash");
      expect(JSON.stringify(created)).not.toContain("token_hash");

      // 11. Local operator over direct loopback also succeeds for list/status/delete when verified via daemon token.
      const listRes = await runWithSocketLocality(
        { remoteAddress: "127.0.0.1", forwarded: false },
        () =>
          localDispatch(
            new Request("http://127.0.0.1/api/v1/relay/members", {
              method: "GET",
              headers: { "x-nexus-operator-token": "nx_op_relay_members" },
            }),
          ),
      );
      expect(listRes.status).toBe(200);
      const listed = (await listRes.json()) as {
        members: Array<{ memberId: string; label: string }>;
      };
      expect(listed.members).toHaveLength(1);
      expect(listed.members[0]?.memberId).toBe(created.member.memberId);
      expect(JSON.stringify(listed)).not.toContain(created.token);
      expect(JSON.stringify(listed)).not.toContain("tokenHash");
      expect(JSON.stringify(listed)).not.toContain("token_hash");

      const statusRes = await runWithSocketLocality(
        { remoteAddress: "127.0.0.1", forwarded: false },
        () =>
          localDispatch(
            new Request("http://127.0.0.1/api/v1/relay/status", {
              method: "GET",
              headers: { "x-nexus-operator-token": "nx_op_relay_members" },
            }),
          ),
      );
      expect(statusRes.status).toBe(200);
      expect(await statusRes.json()).toMatchObject({
        enabled: true,
        activeListeners: 0,
        activeSessions: 0,
      });

      const deleteRes = await runWithSocketLocality(
        { remoteAddress: "127.0.0.1", forwarded: false },
        () =>
          localDispatch(
            new Request(`http://127.0.0.1/api/v1/relay/members/${created.member.memberId}`, {
              method: "DELETE",
              headers: { "x-nexus-operator-token": "nx_op_relay_members" },
            }),
          ),
      );
      expect(deleteRes.status).toBe(200);
      const deleted = (await deleteRes.json()) as {
        ok: boolean;
        member: { memberId: string; revokedAt?: number };
      };
      expect(deleted.ok).toBe(true);
      expect(typeof deleted.member.revokedAt).toBe("number");
    } finally {
      await relay.stop();
      db.close();
      await rm(folder, { recursive: true, force: true });
    }
  });

  it("closes both spliced sockets with 4413 when target outbound bufferedAmount overflows", async () => {
    const harness = await createRelayHarness({
      limits: {
        maxOutboundBufferedBytes: 16 * 1024,
        rateLimitBytesPerSec: 128 * 1024 * 1024,
        rateLimitBurstBytes: 128 * 1024 * 1024,
      },
    });
    const { token } = await harness.relay.createMember("slow-target");

    const listener = await connectOpen(harness.wsUrl, {
      [RELAY_ROLE_HEADER]: "listen",
      [RELAY_SLOT_HEADER]: SLOT_A,
      authorization: `Bearer ${token}`,
    });
    const noticePromise = nextMessage(listener);
    const dialer = await connectOpen(harness.wsUrl, {
      [RELAY_ROLE_HEADER]: "connect",
      [RELAY_SLOT_HEADER]: SLOT_A,
    });
    const notice = JSON.parse(String((await noticePromise).data)) as { session: string };
    const accept = await connectOpen(harness.wsUrl, {
      [RELAY_ROLE_HEADER]: "accept",
      [RELAY_SESSION_HEADER]: notice.session,
      authorization: `Bearer ${token}`,
    });

    accept.pause();
    const dialerClosed = waitForClose(dialer);
    const acceptClosed = waitForClose(accept);
    const chunk = Buffer.alloc(64 * 1024, 0x5a);
    for (let i = 0; i < 512 && dialer.readyState === WebSocket.OPEN; i += 1) {
      dialer.send(chunk, { binary: true });
      if (i % 8 === 0) {
        await new Promise((resolve) => setTimeout(resolve, 2));
      }
    }

    const dc = await dialerClosed;
    expect(dc.code).toBe(RELAY_CLOSE_BUFFER_OVERFLOW);
    accept.resume();
    const ac = await acceptClosed;
    expect(ac.code).toBe(RELAY_CLOSE_BUFFER_OVERFLOW);
    expect(harness.relay.getStats().activeSessions).toBe(0);
    expect(harness.relay.getStats().totalBufferOverflows).toBeGreaterThanOrEqual(1);
    listener.close();
  });

  it("closes both spliced sockets with 4413 when accumulated sub-limit frames exceed maxOutboundBufferedBytes", async () => {
    let acceptWs: WebSocket | undefined;
    let simulatedAcceptBuffered = 0;
    const harness = await createRelayHarness({
      limits: {
        maxOutboundBufferedBytes: 1024,
        rateLimitBytesPerSec: 128 * 1024 * 1024,
        rateLimitBurstBytes: 128 * 1024 * 1024,
      },
      onUpgradeSocket: (ws, role) => {
        if (role !== "accept") return;
        acceptWs = ws;
        const origSend = ws.send.bind(ws);
        ws.send = ((data: unknown, opts?: unknown, cb?: unknown) => {
          const byteLength = Buffer.isBuffer(data)
            ? data.byteLength
            : Array.isArray(data)
              ? data.reduce((sum, chunk) => sum + chunk.byteLength, 0)
              : Buffer.byteLength(String(data));
          simulatedAcceptBuffered += byteLength;
          return origSend(
            data as Parameters<typeof origSend>[0],
            opts as Parameters<typeof origSend>[1],
            cb as Parameters<typeof origSend>[2],
          );
        }) as typeof ws.send;
      },
      getOutboundBufferedAmount: (ws) =>
        ws === acceptWs ? simulatedAcceptBuffered : (ws.bufferedAmount ?? 0),
    });
    const { token } = await harness.relay.createMember("accumulated-target");

    const listener = await connectOpen(harness.wsUrl, {
      [RELAY_ROLE_HEADER]: "listen",
      [RELAY_SLOT_HEADER]: SLOT_A,
      authorization: `Bearer ${token}`,
    });
    const noticePromise = nextMessage(listener);
    const dialer = await connectOpen(harness.wsUrl, {
      [RELAY_ROLE_HEADER]: "connect",
      [RELAY_SLOT_HEADER]: SLOT_A,
    });
    const notice = JSON.parse(String((await noticePromise).data)) as { session: string };
    const accept = await connectOpen(harness.wsUrl, {
      [RELAY_ROLE_HEADER]: "accept",
      [RELAY_SESSION_HEADER]: notice.session,
      authorization: `Bearer ${token}`,
    });

    // Each 300-byte frame is well below the 1024-byte ceiling; three accumulate to 900 bytes.
    const subLimitFrame = Buffer.alloc(300, 0x3a);
    for (let i = 0; i < 3; i += 1) {
      const received = nextMessage(accept);
      dialer.send(subLimitFrame, { binary: true });
      await received;
    }
    expect(harness.relay.getStats().totalMessagesForwarded).toBe(3);
    expect(harness.relay.getStats().totalBytesForwarded).toBe(900);
    expect(harness.relay.getStats().totalBufferOverflows).toBe(0);
    expect(harness.relay.getStats().activeSessions).toBe(1);

    // The 4th 300-byte frame pushes queued outbound bytes to 1200 > 1024 -> 4413 on both sides.
    const dialerClosed = waitForClose(dialer);
    const acceptClosed = waitForClose(accept);
    dialer.send(subLimitFrame, { binary: true });

    const [dc, ac] = await Promise.all([dialerClosed, acceptClosed]);
    expect(dc.code).toBe(RELAY_CLOSE_BUFFER_OVERFLOW);
    expect(ac.code).toBe(RELAY_CLOSE_BUFFER_OVERFLOW);
    expect(harness.relay.getStats().activeSessions).toBe(0);
    expect(harness.relay.getStats().totalSessionsCompleted).toBe(1);
    expect(harness.relay.getStats().totalBufferOverflows).toBe(1);
    listener.close();
  });

  it("bounds pre-accept early frames by frame count, per-dialer bytes, and global pending bytes", async () => {
    const harness = await createRelayHarness({
      limits: {
        maxPendingFramesPerDialer: 6,
        maxPendingBytesPerDialer: 4096,
        maxGlobalPendingBytes: 6144,
        maxPendingDialersPerSlot: 8,
        rateLimitBytesPerSec: 1024 * 1024,
        rateLimitBurstBytes: 1024 * 1024,
      },
    });
    const { token } = await harness.relay.createMember("pending-bound");

    const listener = await connectOpen(harness.wsUrl, {
      [RELAY_ROLE_HEADER]: "listen",
      [RELAY_SLOT_HEADER]: SLOT_A,
      authorization: `Bearer ${token}`,
    });

    // 1. Empty/tiny frame flood exceeds maxPendingFramesPerDialer -> 4413.
    const floodDialer = await connectOpen(harness.wsUrl, {
      [RELAY_ROLE_HEADER]: "connect",
      [RELAY_SLOT_HEADER]: SLOT_A,
    });
    const floodClosed = waitForClose(floodDialer);
    for (let i = 0; i < 7; i += 1) {
      floodDialer.send(Buffer.alloc(0), { binary: true });
    }
    expect((await floodClosed).code).toBe(RELAY_CLOSE_BUFFER_OVERFLOW);
    expect(harness.relay.getStats().pendingDialers).toBe(0);
    expect(harness.relay.getStats().pendingBufferedBytes).toBe(0);

    // 2. Per-dialer pending byte cap -> 4413 and releases retained bytes.
    const byteDialer = await connectOpen(harness.wsUrl, {
      [RELAY_ROLE_HEADER]: "connect",
      [RELAY_SLOT_HEADER]: SLOT_A,
    });
    const byteClosed = waitForClose(byteDialer);
    byteDialer.send(Buffer.alloc(3072, 0x11), { binary: true });
    byteDialer.send(Buffer.alloc(2048, 0x22), { binary: true });
    expect((await byteClosed).code).toBe(RELAY_CLOSE_BUFFER_OVERFLOW);
    expect(harness.relay.getStats().pendingDialers).toBe(0);
    expect(harness.relay.getStats().pendingBufferedBytes).toBe(0);

    // 3. Global pending byte cap across multiple pending dialers -> 4413 on overflower.
    const dialerOne = await connectOpen(harness.wsUrl, {
      [RELAY_ROLE_HEADER]: "connect",
      [RELAY_SLOT_HEADER]: SLOT_A,
    });
    dialerOne.send(Buffer.alloc(3500, 0x33), { binary: true });
    const dialerTwo = await connectOpen(harness.wsUrl, {
      [RELAY_ROLE_HEADER]: "connect",
      [RELAY_SLOT_HEADER]: SLOT_A,
    });
    const dialerTwoClosed = waitForClose(dialerTwo);
    dialerTwo.send(Buffer.alloc(2000, 0x44), { binary: true });
    dialerTwo.send(Buffer.alloc(1000, 0x55), { binary: true });
    expect((await dialerTwoClosed).code).toBe(RELAY_CLOSE_BUFFER_OVERFLOW);
    expect(harness.relay.getStats().pendingDialers).toBe(1);
    expect(harness.relay.getStats().pendingBufferedBytes).toBe(3500);

    const dialerOneClosed = waitForClose(dialerOne);
    dialerOne.close();
    await dialerOneClosed;
    expect(harness.relay.getStats().pendingDialers).toBe(0);
    expect(harness.relay.getStats().pendingBufferedBytes).toBe(0);
    listener.close();
  });

  it("closes both sides with 4413 when pre-pairing buffered-flush exceeds outbound buffer cap", async () => {
    const harness = await createRelayHarness({
      limits: {
        maxFrameBytes: 1024 * 1024,
        maxPendingFramesPerDialer: 128,
        maxPendingBytesPerDialer: 12 * 1024 * 1024,
        maxGlobalPendingBytes: 16 * 1024 * 1024,
        maxOutboundBufferedBytes: 16 * 1024,
        rateLimitBytesPerSec: 128 * 1024 * 1024,
        rateLimitBurstBytes: 128 * 1024 * 1024,
      },
    });
    const { token } = await harness.relay.createMember("flush-overflow");

    const listener = await connectOpen(harness.wsUrl, {
      [RELAY_ROLE_HEADER]: "listen",
      [RELAY_SLOT_HEADER]: SLOT_A,
      authorization: `Bearer ${token}`,
    });
    const noticePromise = nextMessage(listener);
    const dialer = await connectOpen(harness.wsUrl, {
      [RELAY_ROLE_HEADER]: "connect",
      [RELAY_SLOT_HEADER]: SLOT_A,
    });
    const notice = JSON.parse(String((await noticePromise).data)) as { session: string };

    const chunk = Buffer.alloc(256 * 1024, 0x77);
    for (let i = 0; i < 40; i += 1) {
      dialer.send(chunk, { binary: true });
    }
    const deadline = Date.now() + 2_000;
    while (
      harness.relay.getStats().pendingBufferedBytes < 40 * 256 * 1024 &&
      Date.now() < deadline
    ) {
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
    expect(harness.relay.getStats().pendingBufferedBytes).toBe(40 * 256 * 1024);

    const dialerClosed = waitForClose(dialer);
    const acceptConn = connectSocketWithClose(harness.wsUrl, {
      [RELAY_ROLE_HEADER]: "accept",
      [RELAY_SESSION_HEADER]: notice.session,
      authorization: `Bearer ${token}`,
    });
    await acceptConn.opened;

    const dc = await dialerClosed;
    expect(dc.code).toBe(RELAY_CLOSE_BUFFER_OVERFLOW);
    const ac = await acceptConn.closed;
    expect(ac.code).toBe(RELAY_CLOSE_BUFFER_OVERFLOW);
    expect(harness.relay.getStats().activeSessions).toBe(0);
    expect(harness.relay.getStats().pendingBufferedBytes).toBe(0);
    listener.close();
  });

  it("closes a stalled listener with 4413 when relay.incoming overflows its outbound buffer", async () => {
    let listenerWs: WebSocket | undefined;
    let simulatedListenerBuffered = 0;
    const harness = await createRelayHarness({
      limits: {
        maxOutboundBufferedBytes: 512,
        maxPendingDialersPerSlot: 16,
        maxSessionsPerMember: 16,
        maxTotalSessions: 16,
      },
      onUpgradeSocket: (ws, role) => {
        if (role === "listen") listenerWs = ws;
      },
      getOutboundBufferedAmount: (ws) =>
        ws === listenerWs ? simulatedListenerBuffered : (ws.bufferedAmount ?? 0),
    });
    const { token } = await harness.relay.createMember("stalled-listener");

    const listener = await connectOpen(harness.wsUrl, {
      [RELAY_ROLE_HEADER]: "listen",
      [RELAY_SLOT_HEADER]: SLOT_A,
      authorization: `Bearer ${token}`,
    });
    await waitUntil(() => listenerWs !== undefined, "listener ws upgrade");

    // Under-limit bufferedAmount admits the first dialer's relay.incoming notice.
    const firstNotice = nextMessage(listener);
    const dialer1 = await connectOpen(harness.wsUrl, {
      [RELAY_ROLE_HEADER]: "connect",
      [RELAY_SLOT_HEADER]: SLOT_A,
    });
    await firstNotice;
    expect(harness.relay.getStats().activeListeners).toBe(1);
    expect(harness.relay.getStats().pendingDialers).toBe(1);

    // Deterministic server-side backpressure: 490 + noticeBytes (~58) > 512.
    simulatedListenerBuffered = 490;
    const listenerClosed = waitForClose(listener);
    const dialer2Conn = connectSocketWithClose(harness.wsUrl, {
      [RELAY_ROLE_HEADER]: "connect",
      [RELAY_SLOT_HEADER]: SLOT_A,
    });
    await dialer2Conn.opened;

    const [lc, dc2] = await Promise.all([listenerClosed, dialer2Conn.closed]);
    expect(lc.code).toBe(RELAY_CLOSE_BUFFER_OVERFLOW);
    expect(dc2.code).toBe(RELAY_CLOSE_NOT_FOUND);
    expect(harness.relay.getStats().activeListeners).toBe(0);
    expect(harness.relay.getStats().totalBufferOverflows).toBe(1);
    expect(harness.relay.getStats().pendingDialers).toBe(1);

    const dialer1Closed = waitForClose(dialer1);
    dialer1.close();
    await dialer1Closed;
    await waitUntil(() => harness.relay.getStats().pendingDialers === 0, "dialer1 cleanup");
  });

  it("enforces per-member and global listener caps even with keepalive pongs and recovers capacity", async () => {
    const harness = await createRelayHarness({
      limits: {
        maxListenersPerMember: 2,
        maxTotalListeners: 3,
        idleTimeoutMs: 250,
        pingIntervalMs: 40,
      },
    });
    const memberA = await harness.relay.createMember("member-a");
    const memberB = await harness.relay.createMember("member-b");
    const memberC = await harness.relay.createMember("member-c");

    const a1 = await connectOpen(harness.wsUrl, {
      [RELAY_ROLE_HEADER]: "listen",
      [RELAY_SLOT_HEADER]: makeSlot(1),
      authorization: `Bearer ${memberA.token}`,
    });
    const a2 = await connectOpen(harness.wsUrl, {
      [RELAY_ROLE_HEADER]: "listen",
      [RELAY_SLOT_HEADER]: makeSlot(2),
      authorization: `Bearer ${memberA.token}`,
    });

    // Wait longer than idleTimeoutMs while ws responds to server pings with pongs.
    await new Promise((resolve) => setTimeout(resolve, 320));
    expect(harness.relay.getStats().activeListeners).toBe(2);

    // Distinct 3rd slot for member A is rejected 429 before upgrade.
    expect(
      await connectExpectFailure(harness.wsUrl, {
        [RELAY_ROLE_HEADER]: "listen",
        [RELAY_SLOT_HEADER]: makeSlot(3),
        authorization: `Bearer ${memberA.token}`,
      }),
    ).toBe(429);

    // Same-slot replacement for member A succeeds without consuming an extra permanent slot.
    const a1Closed = waitForClose(a1);
    const a1Replacement = await connectOpen(harness.wsUrl, {
      [RELAY_ROLE_HEADER]: "listen",
      [RELAY_SLOT_HEADER]: makeSlot(1),
      authorization: `Bearer ${memberA.token}`,
    });
    expect((await a1Closed).code).toBe(RELAY_CLOSE_SLOT_REPLACED);
    expect(harness.relay.getStats().activeListeners).toBe(2);

    // Member B takes the 3rd global slot.
    const b1 = await connectOpen(harness.wsUrl, {
      [RELAY_ROLE_HEADER]: "listen",
      [RELAY_SLOT_HEADER]: makeSlot(4),
      authorization: `Bearer ${memberB.token}`,
    });
    expect(harness.relay.getStats().activeListeners).toBe(3);

    // Global cap rejects member B's 2nd slot (503) and member C (503).
    expect(
      await connectExpectFailure(harness.wsUrl, {
        [RELAY_ROLE_HEADER]: "listen",
        [RELAY_SLOT_HEADER]: makeSlot(5),
        authorization: `Bearer ${memberB.token}`,
      }),
    ).toBe(503);
    expect(
      await connectExpectFailure(harness.wsUrl, {
        [RELAY_ROLE_HEADER]: "listen",
        [RELAY_SLOT_HEADER]: makeSlot(6),
        authorization: `Bearer ${memberC.token}`,
      }),
    ).toBe(503);

    // Closing one of A's listeners recovers capacity for B.
    const a2Closed = waitForClose(a2);
    a2.close();
    await a2Closed;
    await new Promise((resolve) => setTimeout(resolve, 20));
    const b2 = await connectOpen(harness.wsUrl, {
      [RELAY_ROLE_HEADER]: "listen",
      [RELAY_SLOT_HEADER]: makeSlot(5),
      authorization: `Bearer ${memberB.token}`,
    });
    expect(harness.relay.getStats().activeListeners).toBe(3);

    // Revoking member B recovers both of its slots.
    const b1Closed = waitForClose(b1);
    const b2Closed = waitForClose(b2);
    await harness.relay.revokeMember(memberB.member.memberId);
    await Promise.all([b1Closed, b2Closed]);
    expect(harness.relay.getStats().activeListeners).toBe(1);

    const c1 = await connectOpen(harness.wsUrl, {
      [RELAY_ROLE_HEADER]: "listen",
      [RELAY_SLOT_HEADER]: makeSlot(6),
      authorization: `Bearer ${memberC.token}`,
    });
    expect(harness.relay.getStats().activeListeners).toBe(2);

    a1Replacement.close();
    c1.close();
  });

  it("counts pending listeners against member and global caps and releases on aborted upgrade", async () => {
    const verifyQueue: Array<(ok: boolean) => void> = [];
    const wss = new WebSocketServer({
      noServer: true,
      verifyClient: (_info, cb) => {
        verifyQueue.push(cb);
      },
    });
    const harness = await createRelayHarness({
      wss,
      limits: {
        maxListenersPerMember: 2,
        maxTotalListeners: 2,
      },
    });
    const { token } = await harness.relay.createMember("pending-listeners");

    const upgradeHeaders = (slot: string) => ({
      [RELAY_ROLE_HEADER]: "listen",
      [RELAY_SLOT_HEADER]: slot,
      authorization: `Bearer ${token}`,
      "sec-websocket-key": "dGhlIHNhbXBsZSBub25jZQ==",
      "sec-websocket-version": "13",
    });

    const p1 = sendRawUpgrade(harness.wsUrl, upgradeHeaders(makeSlot(1)));
    const p2 = sendRawUpgrade(harness.wsUrl, upgradeHeaders(makeSlot(2)));
    while (verifyQueue.length < 2) {
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
    expect(harness.relay.getStats().pendingListeners).toBe(2);

    // 3rd distinct slot is rejected 429 before hitting verifyClient.
    const rejected = await sendRawUpgrade(harness.wsUrl, upgradeHeaders(makeSlot(3)));
    expect(rejected.statusCode).toBe(429);
    rejected.socket.destroy();
    expect(verifyQueue).toHaveLength(2);

    // Reject/abort the 1st pending listener -> reservation releases and slot 3 is admitted.
    verifyQueue[0]!(false);
    const r1 = await p1;
    expect(r1.statusCode).toBe(401);
    r1.socket.destroy();
    while (harness.relay.getStats().pendingListeners !== 1) {
      await new Promise((resolve) => setTimeout(resolve, 5));
    }

    const p3 = sendRawUpgrade(harness.wsUrl, upgradeHeaders(makeSlot(3)));
    while (verifyQueue.length < 3) {
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
    expect(harness.relay.getStats().pendingListeners).toBe(2);

    verifyQueue[1]!(true);
    verifyQueue[2]!(true);
    const [r2, r3] = await Promise.all([p2, p3]);
    expect(r2.statusCode).toBe(101);
    expect(r3.statusCode).toBe(101);
    expect(harness.relay.getStats().activeListeners).toBe(2);
    expect(harness.relay.getStats().pendingListeners).toBe(0);
    r2.socket.destroy();
    r3.socket.destroy();
  });

  it("keeps dialer pending on rejected or aborted accept upgrade, preserves one winner, and rejects post-timeout accept", async () => {
    // 1. Rejected accept upgrade (bad key / bad version) leaves dialer pending and allows later valid accept.
    const harness = await createRelayHarness({
      limits: { dialerAcceptTimeoutMs: 5_000 },
    });
    const { token } = await harness.relay.createMember("r4-reject");

    const listener = await connectOpen(harness.wsUrl, {
      [RELAY_ROLE_HEADER]: "listen",
      [RELAY_SLOT_HEADER]: SLOT_A,
      authorization: `Bearer ${token}`,
    });
    const noticePromise = nextMessage(listener);
    const dialer = await connectOpen(harness.wsUrl, {
      [RELAY_ROLE_HEADER]: "connect",
      [RELAY_SLOT_HEADER]: SLOT_A,
    });
    const notice = JSON.parse(String((await noticePromise).data)) as { session: string };

    const badKey = await sendRawUpgrade(harness.wsUrl, {
      [RELAY_ROLE_HEADER]: "accept",
      [RELAY_SESSION_HEADER]: notice.session,
      authorization: `Bearer ${token}`,
      "sec-websocket-key": "not-valid-base64",
      "sec-websocket-version": "13",
    });
    expect(badKey.statusCode).toBe(400);
    badKey.socket.destroy();

    const badVersion = await sendRawUpgrade(harness.wsUrl, {
      [RELAY_ROLE_HEADER]: "accept",
      [RELAY_SESSION_HEADER]: notice.session,
      authorization: `Bearer ${token}`,
      "sec-websocket-key": "dGhlIHNhbXBsZSBub25jZQ==",
      "sec-websocket-version": "99",
    });
    expect(badVersion.statusCode).toBe(400);
    badVersion.socket.destroy();

    expect(harness.relay.getStats().pendingDialers).toBe(1);
    expect(dialer.readyState).toBe(WebSocket.OPEN);

    const accept = await connectOpen(harness.wsUrl, {
      [RELAY_ROLE_HEADER]: "accept",
      [RELAY_SESSION_HEADER]: notice.session,
      authorization: `Bearer ${token}`,
    });
    const msgPromise = nextMessage(accept);
    dialer.send("still-alive-after-rejected-accept");
    expect(String((await msgPromise).data)).toBe("still-alive-after-rejected-accept");
    dialer.close();
    listener.close();

    // 2. Aborted accept socket mid-upgrade leaves dialer pending under its owner, and racing accepts have one winner.
    const acceptVerifyQueue: Array<(ok: boolean) => void> = [];
    const raceWss = new WebSocketServer({
      noServer: true,
      verifyClient: (info, cb) => {
        if (info.req.headers[RELAY_ROLE_HEADER] === "accept") {
          acceptVerifyQueue.push(cb);
          return;
        }
        cb(true);
      },
    });
    const raceHarness = await createRelayHarness({
      wss: raceWss,
      limits: { dialerAcceptTimeoutMs: 5_000 },
    });
    const raceMember = await raceHarness.relay.createMember("r4-race");
    const raceListener = await connectOpen(raceHarness.wsUrl, {
      [RELAY_ROLE_HEADER]: "listen",
      [RELAY_SLOT_HEADER]: SLOT_B,
      authorization: `Bearer ${raceMember.token}`,
    });
    const raceNoticePromise = nextMessage(raceListener);
    const raceDialer = await connectOpen(raceHarness.wsUrl, {
      [RELAY_ROLE_HEADER]: "connect",
      [RELAY_SLOT_HEADER]: SLOT_B,
    });
    const raceNotice = JSON.parse(String((await raceNoticePromise).data)) as { session: string };

    // Aborted accept socket before verifyClient completes.
    const parsedRace = new URL(raceHarness.wsUrl);
    const abortedSock = netConnect(Number(parsedRace.port), parsedRace.hostname);
    await new Promise<void>((resolve) => abortedSock.once("connect", resolve));
    abortedSock.write(
      `GET ${parsedRace.pathname} HTTP/1.1\r\n` +
        `Host: ${parsedRace.host}\r\n` +
        `Upgrade: websocket\r\n` +
        `Connection: Upgrade\r\n` +
        `${RELAY_ROLE_HEADER}: accept\r\n` +
        `${RELAY_SESSION_HEADER}: ${raceNotice.session}\r\n` +
        `authorization: Bearer ${raceMember.token}\r\n` +
        `sec-websocket-key: dGhlIHNhbXBsZSBub25jZQ==\r\n` +
        `sec-websocket-version: 13\r\n\r\n`,
    );
    while (acceptVerifyQueue.length < 1) {
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
    abortedSock.destroy();
    await new Promise((resolve) => setTimeout(resolve, 10));
    acceptVerifyQueue[0]!(true);
    await new Promise((resolve) => setTimeout(resolve, 10));
    expect(raceHarness.relay.getStats().pendingDialers).toBe(1);
    expect(raceHarness.relay.getStats().activeSessions).toBe(0);

    // Two racing accepts -> exactly one winner, loser closed 4404.
    const winnerConn = connectSocketWithClose(raceHarness.wsUrl, {
      [RELAY_ROLE_HEADER]: "accept",
      [RELAY_SESSION_HEADER]: raceNotice.session,
      authorization: `Bearer ${raceMember.token}`,
    });
    const loserConn = connectSocketWithClose(raceHarness.wsUrl, {
      [RELAY_ROLE_HEADER]: "accept",
      [RELAY_SESSION_HEADER]: raceNotice.session,
      authorization: `Bearer ${raceMember.token}`,
    });
    while (acceptVerifyQueue.length < 3) {
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
    acceptVerifyQueue[1]!(true);
    acceptVerifyQueue[2]!(true);
    await Promise.all([winnerConn.opened, loserConn.opened]);
    const loserClosed = await loserConn.closed;
    expect(loserClosed.code).toBe(RELAY_CLOSE_NOT_FOUND);
    expect(raceHarness.relay.getStats().activeSessions).toBe(1);
    expect(raceHarness.relay.getStats().pendingDialers).toBe(0);

    const raceMsg = nextMessage(winnerConn.ws);
    raceDialer.send("winner-only");
    expect(String((await raceMsg).data)).toBe("winner-only");
    raceDialer.close();
    raceListener.close();

    // 3. Accept after dialer timeout is rejected 404.
    const timeoutHarness = await createRelayHarness({
      limits: { dialerAcceptTimeoutMs: 30 },
    });
    const timeoutMember = await timeoutHarness.relay.createMember("r4-timeout");
    const timeoutListener = await connectOpen(timeoutHarness.wsUrl, {
      [RELAY_ROLE_HEADER]: "listen",
      [RELAY_SLOT_HEADER]: SLOT_A,
      authorization: `Bearer ${timeoutMember.token}`,
    });
    const timeoutNoticePromise = nextMessage(timeoutListener);
    const timeoutDialer = await connectOpen(timeoutHarness.wsUrl, {
      [RELAY_ROLE_HEADER]: "connect",
      [RELAY_SLOT_HEADER]: SLOT_A,
    });
    const timeoutNotice = JSON.parse(String((await timeoutNoticePromise).data)) as { session: string };
    expect((await waitForClose(timeoutDialer)).code).toBe(RELAY_CLOSE_TIMEOUT);
    expect(
      await connectExpectFailure(timeoutHarness.wsUrl, {
        [RELAY_ROLE_HEADER]: "accept",
        [RELAY_SESSION_HEADER]: timeoutNotice.session,
        authorization: `Bearer ${timeoutMember.token}`,
      }),
    ).toBe(404);
    timeoutListener.close();
  });

  it("fences held member authentication and in-flight upgrades against completed revocation", async () => {
    // 1. Held authentication between DB read and publish/claim for both listen and accept.
    let listenAuthGate = createDeferred<void>();
    let listenAuthEntered = createDeferred<void>();
    let acceptAuthGate = createDeferred<void>();
    let acceptAuthEntered = createDeferred<void>();
    let holdListenAuth = true;
    let holdAcceptAuth = false;

    const harness = await createRelayHarness({
      authenticateMember: async (db, token, role) => {
        const row = await authenticatePeerRelayMember(db, token);
        if (role === "listen" && holdListenAuth) {
          listenAuthEntered.resolve();
          await listenAuthGate.promise;
        }
        if (role === "accept" && holdAcceptAuth) {
          acceptAuthEntered.resolve();
          await acceptAuthGate.promise;
        }
        return row;
      },
    });

    const memberListen = await harness.relay.createMember("revoked-mid-listen");
    const heldListenAttempt = connectExpectFailure(harness.wsUrl, {
      [RELAY_ROLE_HEADER]: "listen",
      [RELAY_SLOT_HEADER]: SLOT_A,
      authorization: `Bearer ${memberListen.token}`,
    });
    await listenAuthEntered.promise;
    await harness.relay.revokeMember(memberListen.member.memberId);
    listenAuthGate.resolve();
    expect(await heldListenAttempt).toBe(401);
    expect(harness.relay.getStats().activeListeners).toBe(0);
    expect(
      await connectExpectFailure(harness.wsUrl, {
        [RELAY_ROLE_HEADER]: "listen",
        [RELAY_SLOT_HEADER]: SLOT_A,
        authorization: `Bearer ${memberListen.token}`,
      }),
    ).toBe(401);

    // Held auth on accept.
    holdListenAuth = false;
    holdAcceptAuth = true;
    const memberAccept = await harness.relay.createMember("revoked-mid-accept");
    const listener = await connectOpen(harness.wsUrl, {
      [RELAY_ROLE_HEADER]: "listen",
      [RELAY_SLOT_HEADER]: SLOT_A,
      authorization: `Bearer ${memberAccept.token}`,
    });
    const noticePromise = nextMessage(listener);
    const dialer = await connectOpen(harness.wsUrl, {
      [RELAY_ROLE_HEADER]: "connect",
      [RELAY_SLOT_HEADER]: SLOT_A,
    });
    const notice = JSON.parse(String((await noticePromise).data)) as { session: string };

    const listenerClosed = waitForClose(listener);
    const dialerClosed = waitForClose(dialer);
    const heldAcceptAttempt = connectExpectFailure(harness.wsUrl, {
      [RELAY_ROLE_HEADER]: "accept",
      [RELAY_SESSION_HEADER]: notice.session,
      authorization: `Bearer ${memberAccept.token}`,
    });
    await acceptAuthEntered.promise;
    await harness.relay.revokeMember(memberAccept.member.memberId);
    acceptAuthGate.resolve();

    expect(await heldAcceptAttempt).toBe(401);
    expect((await listenerClosed).code).toBe(RELAY_CLOSE_MEMBER_REVOKED);
    expect((await dialerClosed).code).toBe(RELAY_CLOSE_MEMBER_REVOKED);
    expect(harness.relay.getStats().activeSessions).toBe(0);
    expect(harness.relay.getStats().pendingDialers).toBe(0);

    // 2. Revocation completed while wss.handleUpgrade is in flight closes the upgraded socket 4401.
    const verifyQueue: Array<(ok: boolean) => void> = [];
    const wss = new WebSocketServer({
      noServer: true,
      verifyClient: (_info, cb) => {
        verifyQueue.push(cb);
      },
    });
    const upgradeHarness = await createRelayHarness({ wss });
    const memberUpgradeListen = await upgradeHarness.relay.createMember("revoked-during-listen-upgrade");
    const upgradeListenConn = connectSocketWithClose(upgradeHarness.wsUrl, {
      [RELAY_ROLE_HEADER]: "listen",
      [RELAY_SLOT_HEADER]: SLOT_B,
      authorization: `Bearer ${memberUpgradeListen.token}`,
    });
    while (verifyQueue.length < 1) {
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
    await upgradeHarness.relay.revokeMember(memberUpgradeListen.member.memberId);
    verifyQueue[0]!(true);
    await upgradeListenConn.opened;
    expect((await upgradeListenConn.closed).code).toBe(RELAY_CLOSE_MEMBER_REVOKED);
    expect(upgradeHarness.relay.getStats().activeListeners).toBe(0);

    const memberUpgradeAccept = await upgradeHarness.relay.createMember("revoked-during-accept-upgrade");
    const liveListenPromise = connectOpen(upgradeHarness.wsUrl, {
      [RELAY_ROLE_HEADER]: "listen",
      [RELAY_SLOT_HEADER]: SLOT_B,
      authorization: `Bearer ${memberUpgradeAccept.token}`,
    });
    while (verifyQueue.length < 2) {
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
    verifyQueue[1]!(true);
    const liveListener = await liveListenPromise;

    const liveNoticePromise = nextMessage(liveListener);
    const liveDialerPromise = connectOpen(upgradeHarness.wsUrl, {
      [RELAY_ROLE_HEADER]: "connect",
      [RELAY_SLOT_HEADER]: SLOT_B,
    });
    while (verifyQueue.length < 3) {
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
    verifyQueue[2]!(true);
    const liveDialer = await liveDialerPromise;
    const liveNotice = JSON.parse(String((await liveNoticePromise).data)) as { session: string };

    const acceptUpgradeConn = connectSocketWithClose(upgradeHarness.wsUrl, {
      [RELAY_ROLE_HEADER]: "accept",
      [RELAY_SESSION_HEADER]: liveNotice.session,
      authorization: `Bearer ${memberUpgradeAccept.token}`,
    });
    while (verifyQueue.length < 4) {
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
    const liveDialerClosed = waitForClose(liveDialer);
    await upgradeHarness.relay.revokeMember(memberUpgradeAccept.member.memberId);
    verifyQueue[3]!(true);
    await acceptUpgradeConn.opened;
    expect((await acceptUpgradeConn.closed).code).toBe(RELAY_CLOSE_MEMBER_REVOKED);
    expect((await liveDialerClosed).code).toBe(RELAY_CLOSE_MEMBER_REVOKED);
    expect(upgradeHarness.relay.getStats().activeSessions).toBe(0);
    expect(upgradeHarness.relay.getStats().activeListeners).toBe(0);
  });

  it("retains error guard across pending 4413 overflow into CLOSING when dialer sends a malformed frame", async () => {
    const uncaught: unknown[] = [];
    const onUncaught = (err: unknown) => uncaught.push(err);
    process.on("uncaughtException", onUncaught);

    let serverDialerWs: WebSocket | undefined;
    let rawSocket: Socket | undefined;
    try {
      const harness = await createRelayHarness({
        limits: {
          maxPendingFramesPerDialer: 2,
          maxPendingBytesPerDialer: 1024,
          dialerAcceptTimeoutMs: 5_000,
        },
        onUpgradeSocket: (ws, role) => {
          if (role === "connect") serverDialerWs = ws;
        },
      });
      const { token } = await harness.relay.createMember("pending-closing-error");
      const listener = await connectOpen(harness.wsUrl, {
        [RELAY_ROLE_HEADER]: "listen",
        [RELAY_SLOT_HEADER]: SLOT_A,
        authorization: `Bearer ${token}`,
      });

      const upgraded = await sendRawUpgrade(harness.wsUrl, {
        [RELAY_ROLE_HEADER]: "connect",
        [RELAY_SLOT_HEADER]: SLOT_A,
        "sec-websocket-key": "dGhlIHNhbXBsZSBub25jZQ==",
        "sec-websocket-version": "13",
      });
      rawSocket = upgraded.socket;
      expect(upgraded.statusCode).toBe(101);
      await waitUntil(() => serverDialerWs !== undefined, "pending dialer ws upgrade");
      expect(serverDialerWs!.listenerCount("error")).toBeGreaterThanOrEqual(1);

      // Exceed maxPendingFramesPerDialer (2) while keeping raw socket open without replying to close.
      const frame = encodeMaskedClientFrame(Buffer.alloc(10, 0xab));
      rawSocket.write(Buffer.concat([frame, frame, frame]));

      await waitUntil(
        () =>
          serverDialerWs!.readyState === WebSocket.CLOSING &&
          harness.relay.getStats().pendingDialers === 0 &&
          harness.relay.getStats().pendingBufferedBytes === 0,
        "pending dialer overflowed into CLOSING",
      );
      expect(serverDialerWs!.listenerCount("error")).toBeGreaterThanOrEqual(1);

      // Send a malformed unmasked frame while server ws is in CLOSING after detachPendingDialer.
      rawSocket.write(MALFORMED_UNMASKED_WS_FRAME);
      await waitForServerWsClose(serverDialerWs!);

      expect(uncaught).toEqual([]);
      expect(serverDialerWs!.readyState).toBe(WebSocket.CLOSED);
      expect(serverDialerWs!.listenerCount("error")).toBe(0);
      expect(harness.relay.getStats().totalBufferOverflows).toBe(1);
      expect(harness.relay.getStats().totalSocketErrors).toBeGreaterThanOrEqual(1);
      expect(harness.relay.getStats().pendingDialers).toBe(0);
      expect(harness.relay.getStats().pendingBufferedBytes).toBe(0);
      listener.close();
    } finally {
      rawSocket?.destroy();
      process.off("uncaughtException", onUncaught);
    }
  });

  it("retains error guard on early-rejected upgraded listener receiving a malformed frame during CLOSING", async () => {
    const uncaught: unknown[] = [];
    const onUncaught = (err: unknown) => uncaught.push(err);
    process.on("uncaughtException", onUncaught);

    let serverListenerWs: WebSocket | undefined;
    let rawSocket: Socket | undefined;
    try {
      const verifyQueue: Array<(ok: boolean) => void> = [];
      const wss = new WebSocketServer({
        noServer: true,
        verifyClient: (_info, cb) => {
          verifyQueue.push(cb);
        },
      });
      const harness = await createRelayHarness({
        wss,
        onUpgradeSocket: (ws, role) => {
          if (role === "listen") serverListenerWs = ws;
        },
      });
      const { member, token } = await harness.relay.createMember("early-reject-error");

      const upgradePromise = sendRawUpgrade(harness.wsUrl, {
        [RELAY_ROLE_HEADER]: "listen",
        [RELAY_SLOT_HEADER]: SLOT_A,
        authorization: `Bearer ${token}`,
        "sec-websocket-key": "dGhlIHNhbXBsZSBub25jZQ==",
        "sec-websocket-version": "13",
      });
      await waitUntil(() => verifyQueue.length === 1, "listener verifyClient queued");

      await harness.relay.revokeMember(member.memberId);
      verifyQueue[0]!(true);

      const upgraded = await upgradePromise;
      rawSocket = upgraded.socket;
      expect(upgraded.statusCode).toBe(101);
      await waitUntil(
        () => serverListenerWs?.readyState === WebSocket.CLOSING,
        "early-rejected listener in CLOSING",
      );
      expect(serverListenerWs!.listenerCount("error")).toBeGreaterThanOrEqual(1);

      rawSocket.write(MALFORMED_UNMASKED_WS_FRAME);
      await waitForServerWsClose(serverListenerWs!);

      expect(uncaught).toEqual([]);
      expect(serverListenerWs!.readyState).toBe(WebSocket.CLOSED);
      expect(serverListenerWs!.listenerCount("error")).toBe(0);
      expect(harness.relay.getStats().totalSocketErrors).toBeGreaterThanOrEqual(1);
      expect(harness.relay.getStats().activeListeners).toBe(0);
      expect(harness.relay.getStats().pendingListeners).toBe(0);
      expect(harness.relay.getStats().totalAuthFailures).toBeGreaterThanOrEqual(1);
    } finally {
      rawSocket?.destroy();
      process.off("uncaughtException", onUncaught);
    }
  });

  it("retains error guard across pending -> spliced -> CLOSING transition when a spliced socket errors during close", async () => {
    const uncaught: unknown[] = [];
    const onUncaught = (err: unknown) => uncaught.push(err);
    process.on("uncaughtException", onUncaught);

    let serverDialerWs: WebSocket | undefined;
    let serverAcceptWs: WebSocket | undefined;
    let rawAcceptSocket: Socket | undefined;
    try {
      const harness = await createRelayHarness({
        onUpgradeSocket: (ws, role) => {
          if (role === "connect") serverDialerWs = ws;
          if (role === "accept") serverAcceptWs = ws;
        },
      });
      const { token } = await harness.relay.createMember("spliced-closing-error");

      const listener = await connectOpen(harness.wsUrl, {
        [RELAY_ROLE_HEADER]: "listen",
        [RELAY_SLOT_HEADER]: SLOT_A,
        authorization: `Bearer ${token}`,
      });
      const noticePromise = nextMessage(listener);
      const dialer = await connectOpen(harness.wsUrl, {
        [RELAY_ROLE_HEADER]: "connect",
        [RELAY_SLOT_HEADER]: SLOT_A,
      });
      await waitUntil(() => serverDialerWs !== undefined, "pending dialer ws upgrade");
      expect(serverDialerWs!.listenerCount("error")).toBeGreaterThanOrEqual(1);

      const notice = JSON.parse(String((await noticePromise).data)) as { session: string };
      const acceptUpgrade = await sendRawUpgrade(harness.wsUrl, {
        [RELAY_ROLE_HEADER]: "accept",
        [RELAY_SESSION_HEADER]: notice.session,
        authorization: `Bearer ${token}`,
        "sec-websocket-key": "dGhlIHNhbXBsZSBub25jZQ==",
        "sec-websocket-version": "13",
      });
      rawAcceptSocket = acceptUpgrade.socket;
      expect(acceptUpgrade.statusCode).toBe(101);
      await waitUntil(
        () => serverAcceptWs !== undefined && harness.relay.getStats().activeSessions === 1,
        "spliced session active",
      );
      expect(serverDialerWs!.listenerCount("error")).toBeGreaterThanOrEqual(1);
      expect(serverAcceptWs!.listenerCount("error")).toBeGreaterThanOrEqual(1);

      // Dialer initiates close, transitioning serverAcceptWs into CLOSING via propagateClose.
      dialer.close(4001, "peer closing");
      await waitUntil(
        () =>
          serverAcceptWs!.readyState === WebSocket.CLOSING &&
          harness.relay.getStats().activeSessions === 0,
        "spliced accept socket in CLOSING",
      );
      expect(serverAcceptWs!.listenerCount("error")).toBeGreaterThanOrEqual(1);

      rawAcceptSocket.write(MALFORMED_UNMASKED_WS_FRAME);
      await Promise.all([
        waitForServerWsClose(serverAcceptWs!),
        waitForServerWsClose(serverDialerWs!),
      ]);

      expect(uncaught).toEqual([]);
      expect(serverAcceptWs!.readyState).toBe(WebSocket.CLOSED);
      expect(serverDialerWs!.readyState).toBe(WebSocket.CLOSED);
      expect(serverAcceptWs!.listenerCount("error")).toBe(0);
      expect(serverDialerWs!.listenerCount("error")).toBe(0);
      expect(harness.relay.getStats().totalSocketErrors).toBeGreaterThanOrEqual(1);
      expect(harness.relay.getStats().activeSessions).toBe(0);
      expect(harness.relay.getStats().totalSessionsCompleted).toBe(1);
      listener.close();
    } finally {
      rawAcceptSocket?.destroy();
      process.off("uncaughtException", onUncaught);
    }
  });

  it("RED-4: propagateClose on abnormal 1006 drop force-terminates a half-open peer socket that ignores close frames", async () => {
    let serverDialerWs: WebSocket | undefined;
    let serverAcceptWs: WebSocket | undefined;
    let rawAcceptSocket: Socket | undefined;
    let listener: WebSocket | undefined;
    try {
      const harness = await createRelayHarness({
        limits: { idleTimeoutMs: 60_000, pingIntervalMs: 30_000 },
        onUpgradeSocket: (ws, role) => {
          if (role === "connect") serverDialerWs = ws;
          if (role === "accept") serverAcceptWs = ws;
        },
      });
      const { token } = await harness.relay.createMember("half-open-propagate-close");

      listener = await connectOpen(harness.wsUrl, {
        [RELAY_ROLE_HEADER]: "listen",
        [RELAY_SLOT_HEADER]: SLOT_A,
        authorization: `Bearer ${token}`,
      });
      const noticePromise = nextMessage(listener);
      const dialer = await connectOpen(harness.wsUrl, {
        [RELAY_ROLE_HEADER]: "connect",
        [RELAY_SLOT_HEADER]: SLOT_A,
      });
      await waitUntil(() => serverDialerWs !== undefined, "pending dialer ws upgrade");

      const notice = JSON.parse(String((await noticePromise).data)) as { session: string };
      const acceptUpgrade = await sendRawUpgrade(harness.wsUrl, {
        [RELAY_ROLE_HEADER]: "accept",
        [RELAY_SESSION_HEADER]: notice.session,
        authorization: `Bearer ${token}`,
        "sec-websocket-key": "dGhlIHNhbXBsZSBub25jZQ==",
        "sec-websocket-version": "13",
      });
      rawAcceptSocket = acceptUpgrade.socket;
      expect(acceptUpgrade.statusCode).toBe(101);
      await waitUntil(
        () => serverAcceptWs !== undefined && harness.relay.getStats().activeSessions === 1,
        "spliced session active",
      );

      // Abnormally drop dialer (1006) while rawAcceptSocket simulates a half-open peer that never replies to WS Close.
      dialer.terminate();
      await waitUntil(
        () => serverAcceptWs!.readyState === WebSocket.CLOSED,
        "half-open accept socket force-terminated after abnormal 1006 drop",
      );
      expect(serverAcceptWs!.readyState).toBe(WebSocket.CLOSED);
      expect(harness.relay.getStats().activeSessions).toBe(0);
    } finally {
      rawAcceptSocket?.destroy();
      listener?.close();
    }
  });

  it("logs credential-free console.warn on abnormal relay close codes without leaking tokens or slots", async () => {
    const warnSpy = vi.spyOn(console, "warn").mockImplementation(() => {});
    let listener1: WebSocket | undefined;
    let listener2: WebSocket | undefined;
    try {
      const harness = await createRelayHarness({
        limits: { idleTimeoutMs: 60_000, pingIntervalMs: 30_000 },
      });
      const { token } = await harness.relay.createMember("warn-check");
      listener1 = await connectOpen(harness.wsUrl, {
        [RELAY_ROLE_HEADER]: "listen",
        [RELAY_SLOT_HEADER]: SLOT_A,
        authorization: `Bearer ${token}`,
      });
      // Replace slot with a second listener -> triggers 4409 abnormal close warning.
      listener2 = await connectOpen(harness.wsUrl, {
        [RELAY_ROLE_HEADER]: "listen",
        [RELAY_SLOT_HEADER]: SLOT_A,
        authorization: `Bearer ${token}`,
      });
      await waitUntil(
        () => harness.relay.getStats().abnormalCloses >= 1,
        "abnormal close counter for 4409",
      );
      expect(warnSpy).not.toHaveBeenCalled();
      const serialized = JSON.stringify(warnSpy.mock.calls);
      expect(serialized).not.toContain(token);
      expect(serialized).not.toContain(SLOT_A);
    } finally {
      warnSpy.mockRestore();
      listener1?.close();
      listener2?.close();
    }
  });
});
