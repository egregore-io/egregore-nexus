// @vitest-environment node
import { EventEmitter, once } from "node:events";
import { createServer as createNetServer, connect as netConnect, type AddressInfo, type Socket } from "node:net";

import { afterEach, describe, expect, it } from "vitest";
import WebSocket, { WebSocketServer } from "ws";

import {
  createLensOutboundQueue,
  LENS_BULK_LOW_WATER_BYTES,
  LENS_PER_MESSAGE_DEFLATE,
} from "./lensOutbound";

const cleanups: Array<() => Promise<void> | void> = [];

afterEach(async () => {
  while (cleanups.length > 0) {
    await Promise.resolve().then(() => cleanups.pop()!()).catch(() => undefined);
  }
});

function createMockWebSocket() {
  const rawSocket = new EventEmitter();
  const transport = new EventEmitter();
  const sent: string[] = [];
  const pings: Buffer[] = [];
  const pendingSendCallbacks: Array<() => void> = [];
  let bufferedAmount = 0;

  const socket = Object.assign(transport, {
    readyState: WebSocket.OPEN,
    _socket: rawSocket,
    get bufferedAmount() {
      return bufferedAmount;
    },
    set bufferedAmount(v: number) {
      bufferedAmount = v;
    },
    send(data: WebSocket.RawData, _opts: { binary: boolean }, cb?: () => void) {
      sent.push(typeof data === "string" ? data : Buffer.from(data as Buffer).toString("utf8"));
      if (cb) pendingSendCallbacks.push(cb);
    },
    ping(data?: Buffer) {
      pings.push(Buffer.isBuffer(data) ? Buffer.from(data) : Buffer.alloc(0));
    },
  });

  const flushSendCallbacks = () => {
    while (pendingSendCallbacks.length > 0) {
      pendingSendCallbacks.shift()!();
    }
  };

  return {
    socket: socket as unknown as WebSocket & { bufferedAmount: number },
    rawSocket,
    sent,
    pings,
    flushSendCallbacks,
  };
}

async function startSlowTcpProxy(
  targetPort: number,
  options: { bytesPerSecond: number; latencyMs: number },
) {
  const activeSockets = new Set<Socket>();
  const timers = new Set<ReturnType<typeof setInterval>>();

  const server = createNetServer((clientSock) => {
    activeSockets.add(clientSock);
    const upstreamSock = netConnect({ host: "127.0.0.1", port: targetPort });
    activeSockets.add(upstreamSock);

    const pipeThrottled = (src: Socket, dst: Socket) => {
      const queue: Array<{ releaseAt: number; buf: Buffer; offset: number }> = [];
      let queuedBytes = 0;
      const tickMs = 15;
      const bytesPerTick = Math.max(1, Math.floor((options.bytesPerSecond * tickMs) / 1000));
      let credit = 0;

      src.on("data", (chunk: Buffer) => {
        queue.push({ releaseAt: Date.now() + options.latencyMs, buf: chunk, offset: 0 });
        queuedBytes += chunk.length;
        if (queuedBytes >= 16 * 1024 && !src.isPaused()) src.pause();
      });

      const timer = setInterval(() => {
        if (dst.destroyed) return;
        const now = Date.now();
        credit = Math.min(credit + bytesPerTick, bytesPerTick * 4);
        while (credit > 0 && queue.length > 0) {
          const head = queue[0]!;
          if (head.releaseAt > now) break;
          const remaining = head.buf.length - head.offset;
          const take = Math.min(credit, remaining);
          dst.write(head.buf.subarray(head.offset, head.offset + take));
          head.offset += take;
          queuedBytes -= take;
          credit -= take;
          if (head.offset >= head.buf.length) queue.shift();
        }
        if (queuedBytes < 8 * 1024 && src.isPaused() && !src.destroyed) src.resume();
      }, tickMs);
      timer.unref();
      timers.add(timer);

      const cleanup = () => {
        clearInterval(timer);
        timers.delete(timer);
      };
      src.once("close", cleanup);
      dst.once("close", cleanup);
    };

    pipeThrottled(upstreamSock, clientSock);
    pipeThrottled(clientSock, upstreamSock);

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

describe("createLensOutboundQueue strict FIFO ordering", () => {
  it("preserves exact big -> small -> end order while waiting on pace probe pong", () => {
    const mock = createMockWebSocket();
    let overflowed = false;
    const queue = createLensOutboundQueue(mock.socket, {
      maxBytes: 4 * 1024 * 1024,
      onOverflow: () => {
        overflowed = true;
      },
    });

    const bigPayload = Buffer.from(JSON.stringify({ id: "big", text: "A".repeat(48 * 1024) }));
    const smallPayload = Buffer.from(JSON.stringify({ id: "small", text: "tail chunk" }));
    const endPayload = Buffer.from(JSON.stringify({ id: "end", kind: "turn_end" }));

    expect(queue.enqueue(bigPayload, false)).toBe(true);
    // Finish sending `big` so the queue enters pace-probe wait (`awaitingPacePong = true`).
    mock.flushSendCallbacks();
    expect(mock.pings).toHaveLength(1);
    expect(mock.pings[0]!.toString("utf8")).toBe("pace");

    // Enqueue small + end while waiting on the pace probe pong. Neither may overtake `big`
    // or transmit before the pace probe confirms `big` has cleared.
    expect(queue.enqueue(smallPayload, false)).toBe(true);
    expect(queue.enqueue(endPayload, false)).toBe(true);
    expect(mock.sent.map((raw) => JSON.parse(raw).id)).toEqual(["big"]);

    // Pace pong arrives -> small and end flush strictly in order behind big.
    mock.socket.emit("pong", Buffer.from("pace"));
    mock.flushSendCallbacks();

    expect(overflowed).toBe(false);
    expect(mock.sent.map((raw) => JSON.parse(raw).id)).toEqual(["big", "small", "end"]);
  });

  it("never lets small frames overtake a big frame waiting on socket drain", () => {
    const mock = createMockWebSocket();
    const queue = createLensOutboundQueue(mock.socket, {
      maxBytes: 4 * 1024 * 1024,
      onOverflow: () => {
        throw new Error("unexpected overflow");
      },
    });

    // Simulate transport backpressure above low-water mark before enqueuing big, small, end.
    mock.socket.bufferedAmount = LENS_BULK_LOW_WATER_BYTES;

    const big = Buffer.from(
      JSON.stringify({ id: "big-backpressure", text: "B".repeat(40 * 1024) }),
    );
    const small = Buffer.from(JSON.stringify({ id: "small-after-big", text: "ok" }));
    const end = Buffer.from(JSON.stringify({ id: "end-after-small", kind: "turn_end" }));

    expect(queue.enqueue(big, false)).toBe(true);
    expect(queue.enqueue(small, false)).toBe(true);
    expect(queue.enqueue(end, false)).toBe(true);

    // Nothing sent yet while `big` is waiting on drain — small/end must NOT jump ahead.
    expect(mock.sent).toEqual([]);

    // Drain clears -> big sends first, waits for pace pong, then small and end follow in order.
    mock.socket.bufferedAmount = 0;
    mock.rawSocket.emit("drain");
    expect(mock.sent.map((raw) => JSON.parse(raw).id)).toEqual(["big-backpressure"]);

    mock.flushSendCallbacks();
    mock.socket.emit("pong", Buffer.from("pace"));
    mock.flushSendCallbacks();

    expect(mock.sent.map((raw) => JSON.parse(raw).id)).toEqual([
      "big-backpressure",
      "small-after-big",
      "end-after-small",
    ]);
  });

  it("delivers big, small, big, small, end in exact FIFO order over a slow throttled WebSocket while allowing control pings", async () => {
    const wss = new WebSocketServer({
      port: 0,
      host: "127.0.0.1",
      perMessageDeflate: LENS_PER_MESSAGE_DEFLATE,
    });
    await once(wss, "listening");
    const serverPort = (wss.address() as AddressInfo).port;
    cleanups.push(async () => {
      for (const ws of wss.clients) ws.terminate();
      wss.close();
      await once(wss, "close");
    });

    const makeIncompressible = (len: number, seed: number) => {
      let x = seed >>> 0;
      const chars = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_";
      let out = "";
      for (let i = 0; i < len; i++) {
        x = (Math.imul(x, 1664525) + 1013904223) >>> 0;
        out += chars[(x >>> 26) & 63]!;
      }
      return out;
    };

    const sequence = [
      { id: "big-first", body: makeIncompressible(48 * 1024, 1) },
      { id: "small-middle", body: "middle piece" },
      { id: "big-second", body: makeIncompressible(48 * 1024, 2) },
      { id: "small-tail", body: "final chunk" },
      { id: "turn-end", body: "done" },
    ];

    wss.on("connection", (ws) => {
      const outbound = createLensOutboundQueue(ws, {
        maxBytes: 4 * 1024 * 1024,
        onOverflow: () => ws.close(4413, "overflow"),
      });
      // Send a control heartbeat ping right after enqueuing the burst to prove pings still pass.
      const heartbeatTimer = setInterval(() => {
        if (ws.readyState === WebSocket.OPEN) {
          ws.ping(Buffer.from("lens"));
        }
      }, 200);
      heartbeatTimer.unref();
      ws.once("close", () => clearInterval(heartbeatTimer));

      for (const item of sequence) {
        outbound.enqueue(Buffer.from(JSON.stringify(item)), false);
      }
    });

    const proxy = await startSlowTcpProxy(serverPort, {
      bytesPerSecond: 32 * 1024,
      latencyMs: 80,
    });
    cleanups.push(() => proxy.stop());

    const client = new WebSocket(`ws://127.0.0.1:${proxy.port}`, {
      perMessageDeflate: true,
    });
    cleanups.push(() => client.terminate());

    const receivedIds: string[] = [];
    let heartbeatPings = 0;
    const finished = new Promise<void>((resolve, reject) => {
      client.on("ping", (data: Buffer) => {
        if (data.equals(Buffer.from("lens"))) heartbeatPings += 1;
      });
      client.on("message", (raw) => {
        const parsed = JSON.parse(raw.toString("utf8"));
        receivedIds.push(parsed.id);
        if (receivedIds.length === sequence.length) resolve();
      });
      client.once("error", reject);
      client.once("close", () => {
        if (receivedIds.length < sequence.length) {
          reject(new Error(`closed early with ${receivedIds.length}/${sequence.length}`));
        }
      });
    });

    await finished;
    expect(receivedIds).toEqual(sequence.map((s) => s.id));
    expect(heartbeatPings).toBeGreaterThanOrEqual(1);
  }, 30_000);
});
