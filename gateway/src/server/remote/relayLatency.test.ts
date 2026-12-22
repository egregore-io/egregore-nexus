// @vitest-environment node
import { EventEmitter } from "node:events";
import { createClient } from "@libsql/client";
import { afterEach, describe, expect, it, vi } from "vitest";
import WebSocket from "ws";

import { migrateGatewayStore } from "../store/migrations";
import { TcpWriteWindow } from "./tcpWriteWindow";
import {
  MAX_STREAM_BUFFER_BYTES,
  parseTunnelFrame,
  TUNNEL_INTERACTIVE_CHUNK_BYTES,
  TUNNEL_WS_BULK_HIGH_WATER_BYTES,
  TUNNEL_WS_INTERACTIVE_HIGH_WATER_BYTES,
  type TunnelFrame,
} from "./tunnelProtocol";
import { TunnelRelay } from "./tunnelRelay";

/** Build a valid minimal TLS 1.2 ClientHello carrying the given SNI hostname. */
function buildClientHello(sni: string): Buffer {
  const hostBytes = Buffer.from(sni, "ascii");
  const sniEntry = Buffer.concat([Buffer.from([0x00, 0x00, hostBytes.length]), hostBytes]);
  const sniList = Buffer.concat([Buffer.from([(sniEntry.length >> 8) & 0xff, sniEntry.length & 0xff]), sniEntry]);
  const sniExt = Buffer.concat([
    Buffer.from([0x00, 0x00, (sniList.length >> 8) & 0xff, sniList.length & 0xff]),
    sniList,
  ]);
  const exts = Buffer.concat([Buffer.from([(sniExt.length >> 8) & 0xff, sniExt.length & 0xff]), sniExt]);
  const body = Buffer.concat([
    Buffer.from([0x03, 0x03]), // TLS 1.2
    Buffer.alloc(32, 0xaa), // random
    Buffer.from([0x00]), // session id len = 0
    Buffer.from([0x00, 0x02, 0x13, 0x01]), // 1 cipher suite
    Buffer.from([0x01, 0x00]), // compression = null
    exts,
  ]);
  const hs = Buffer.concat([
    Buffer.from([0x01, (body.length >> 16) & 0xff, (body.length >> 8) & 0xff, body.length & 0xff]),
    body,
  ]);
  return Buffer.concat([
    Buffer.from([0x16, 0x03, 0x01, (hs.length >> 8) & 0xff, hs.length & 0xff]),
    hs,
  ]);
}

/**
 * Simulates a shared byte-throttled tunnel WebSocket carrier (e.g. 512 KB/s cellular/home uplink)
 * where bulk uploads/downloads and small interactive / TLS-handshake frames share one FIFO TCP stream.
 */
class ThrottledCarrier {
  bufferedAmount = 0;
  private queue: Array<{ bytes: number; onDelivered?: () => void }> = [];
  private timer?: ReturnType<typeof setInterval>;

  constructor(bytesPerSecond: number) {
    const tickMs = 5;
    const bytesPerTick = Math.max(1, Math.floor((bytesPerSecond * tickMs) / 1000));
    this.timer = setInterval(() => {
      let budget = bytesPerTick;
      while (budget > 0 && this.queue.length > 0) {
        const head = this.queue[0]!;
        const take = Math.min(budget, head.bytes);
        head.bytes -= take;
        this.bufferedAmount -= take;
        budget -= take;
        if (head.bytes === 0) {
          this.queue.shift();
          head.onDelivered?.();
        }
      }
    }, tickMs);
    this.timer.unref();
  }

  enqueue(rawBytes: number, onDelivered?: () => void) {
    const wireBytes = Math.ceil(rawBytes * 1.35) + 96;
    this.bufferedAmount += wireBytes;
    this.queue.push({ bytes: wireBytes, onDelivered });
  }

  enqueueWire(wireBytes: number, onDelivered?: () => void) {
    this.bufferedAmount += wireBytes;
    this.queue.push({ bytes: wireBytes, onDelivered });
  }

  close() {
    if (this.timer) {
      clearInterval(this.timer);
      this.timer = undefined;
    }
  }
}

class FakeSniSocket extends EventEmitter {
  remoteAddress = "127.0.0.1";
  destroyed = false;
  paused = false;
  noDelayCalled = false;

  setNoDelay(flag?: boolean) {
    if (flag !== false) this.noDelayCalled = true;
    return this;
  }
  pause() {
    this.paused = true;
    return this;
  }
  resume() {
    this.paused = false;
    return this;
  }
  isPaused() {
    return this.paused;
  }
  write(_data: Buffer, cb?: (err?: Error | null) => void) {
    cb?.(null);
    return true;
  }
  end(cb?: () => void) {
    cb?.();
    return this;
  }
  destroy() {
    this.destroyed = true;
    return this;
  }
}

async function measureConcurrentInteractiveLatencyMs(mode: "legacy_2mb" | "low_latency_128kb") {
  const carrier = new ThrottledCarrier(512 * 1024);
  let peakBuffered = 0;

  const writable = (nextChunkBytes = 0) => {
    if (mode === "legacy_2mb") {
      return carrier.bufferedAmount < MAX_STREAM_BUFFER_BYTES / 2;
    }
    const limit =
      nextChunkBytes > 0 && nextChunkBytes <= TUNNEL_INTERACTIVE_CHUNK_BYTES
        ? TUNNEL_WS_INTERACTIVE_HIGH_WATER_BYTES
        : TUNNEL_WS_BULK_HIGH_WATER_BYTES;
    return carrier.bufferedAmount < limit;
  };

  let bulkConfirmed = 0;
  const bulkWriter = new TcpWriteWindow(
    (chunk) => {
      carrier.enqueue(chunk.length, () => {
        bulkConfirmed += chunk.length;
        bulkWriter.acknowledge(bulkConfirmed);
      });
      if (carrier.bufferedAmount > peakBuffered) {
        peakBuffered = carrier.bufferedAmount;
      }
    },
    writable,
    () => {},
  );

  const bulkDone = new Promise<void>((resolve) => {
    bulkWriter.write(Buffer.alloc(1024 * 1024, 0x42), resolve);
  });

  await new Promise((r) => setTimeout(r, 20));
  const startedAt = Date.now();
  let interactiveDeliveredMs = 0;
  const interactiveDone = new Promise<void>((resolve) => {
    const interactiveWriter = new TcpWriteWindow(
      (chunk) => {
        carrier.enqueue(chunk.length, () => {
          interactiveDeliveredMs = Date.now() - startedAt;
          resolve();
        });
      },
      writable,
      () => {},
    );
    interactiveWriter.write(Buffer.alloc(300, 0x61), () => {});
  });

  await interactiveDone;
  bulkWriter.cancel();
  await bulkDone;
  carrier.close();

  return { interactiveDeliveredMs, peakBuffered };
}

describe("Phone-to-relay latency & shared-WS bufferbloat regression", () => {
  const cleanups: Array<() => Promise<void> | void> = [];

  afterEach(async () => {
    while (cleanups.length > 0) {
      await Promise.resolve().then(() => cleanups.pop()!()).catch(() => undefined);
    }
  });

  it("gates concurrent 64 KiB uploads BEFORE enqueue on production TunnelRelay, preserves pending bytes + FIN, and admits a small prompt immediately", async () => {
    const db = createClient({ url: ":memory:" });
    await migrateGatewayStore(db);
    const relay = new TunnelRelay({
      db: () => db,
      enabled: true,
      relayBaseHost: "relay.test",
    });
    cleanups.push(() => relay.close());

    const carrier = new ThrottledCarrier(512 * 1024); // 512 KB/s throttled relay->desktop link
    cleanups.push(() => carrier.close());

    let peakBuffered = 0;
    const frames: TunnelFrame[] = [];
    const bytesByStream = new Map<string, number>();
    const closedStreams = new Set<string>();
    const openOrder: string[] = [];

    const fakeWs = {
      readyState: WebSocket.OPEN,
      get bufferedAmount() {
        return carrier.bufferedAmount;
      },
      send(raw: string | Buffer) {
        const buf = typeof raw === "string" ? Buffer.from(raw, "utf8") : raw;
        carrier.enqueueWire(buf.length);
        if (carrier.bufferedAmount > peakBuffered) {
          peakBuffered = carrier.bufferedAmount;
        }
        const parsed = parseTunnelFrame(buf);
        if (!parsed) return;
        frames.push(parsed);
        if (parsed.t === "tcp.open") {
          openOrder.push(parsed.streamId);
        } else if (parsed.t === "tcp.data") {
          const decoded = Buffer.from(parsed.chunkB64, "base64");
          bytesByStream.set(parsed.streamId, (bytesByStream.get(parsed.streamId) ?? 0) + decoded.length);
        } else if (parsed.t === "tcp.close") {
          closedStreams.add(parsed.streamId);
        }
      },
      close: vi.fn(),
      terminate: vi.fn(),
    } as unknown as WebSocket;

    // Register a live tunnel directly in TunnelRelay's map so we exercise the real production
    // onSniConnection() -> pumpOutbound() path end-to-end.
    const nodeId = "11111111-1111-4111-8111-111111111111";
    const sniHost = `${nodeId}.relay.test`;
    const tunnels = (relay as unknown as { tunnels: Map<string, unknown> }).tunnels;
    tunnels.set(nodeId, {
      nodeId,
      keyEpoch: 1,
      publicUrl: `https://${sniHost}`,
      ws: fakeWs,
      lastActivityAt: Date.now(),
      streams: new Map(),
      closed: false,
    });

    const onSni = (relay as unknown as { onSniConnection: (s: unknown) => void }).onSniConnection.bind(relay);
    const hello = buildClientHello(sniHost);

    // Open 8 concurrent bulk SNI streams and 1 interactive prompt SNI stream.
    const bulkSockets = Array.from({ length: 8 }, () => new FakeSniSocket());
    const promptSocket = new FakeSniSocket();
    for (const sock of [...bulkSockets, promptSocket]) {
      onSni(sock);
      expect(sock.noDelayCalled).toBe(true);
      sock.emit("data", hello);
    }
    expect(openOrder).toHaveLength(9);
    const bulkStreamIds = openOrder.slice(0, 8);
    const promptStreamId = openOrder[8]!;

    // Fire 8 x 64 KiB bulk uploads + FIN concurrently in the SAME tick!
    const bulkPayload = Buffer.alloc(64 * 1024, 0x55);
    for (const sock of bulkSockets) {
      sock.emit("data", bulkPayload);
      sock.emit("end");
    }

    // Without pre-enqueue gating, 8 x 64 KiB would immediately queue ~683 KiB (> 512 KiB).
    // With pre-enqueue gating, peak buffered stays strictly below the 512 KiB interactive ceiling!
    expect(peakBuffered).toBeLessThan(TUNNEL_WS_INTERACTIVE_HIGH_WATER_BYTES);

    // Fire a 300-byte interactive prompt on the 9th stream while the 8 bulk streams are paused/draining.
    const promptBytesBefore = bytesByStream.get(promptStreamId) ?? 0;
    const promptPayload = Buffer.alloc(300, 0x70);
    promptSocket.emit("data", promptPayload);
    promptSocket.emit("end");

    // The small interactive prompt is admitted IMMEDIATELY in the same tick while bulk streams wait!
    expect((bytesByStream.get(promptStreamId) ?? 0) - promptBytesBefore).toBe(300);
    expect(closedStreams.has(promptStreamId)).toBe(true);
    expect(closedStreams.size).toBeLessThan(9);

    // Wait for all 8 bulk streams' pending bytes + FIN to drain completely intact.
    const deadline = Date.now() + 5_000;
    while (closedStreams.size < 9 && Date.now() < deadline) {
      await new Promise((r) => setTimeout(r, 15));
    }

    expect(closedStreams.size).toBe(9);
    for (const id of bulkStreamIds) {
      expect(bytesByStream.get(id)).toBe(hello.length + bulkPayload.length);
      expect(closedStreams.has(id)).toBe(true);
    }
    expect(bytesByStream.get(promptStreamId)).toBe(hello.length + promptPayload.length);
    expect(peakBuffered).toBeLessThan(TUNNEL_WS_INTERACTIVE_HIGH_WATER_BYTES);
  }, 15_000);

  it("reproduces >1s head-of-line bufferbloat under legacy 2 MiB ceiling and keeps latency low with 128 KiB bulk cap + interactive headroom", async () => {
    const legacy = await measureConcurrentInteractiveLatencyMs("legacy_2mb");
    const fixed = await measureConcurrentInteractiveLatencyMs("low_latency_128kb");

    expect(legacy.peakBuffered).toBeGreaterThan(1024 * 1024);
    expect(legacy.interactiveDeliveredMs).toBeGreaterThan(1500);

    expect(fixed.peakBuffered).toBeLessThan(260 * 1024);
    expect(fixed.interactiveDeliveredMs).toBeLessThan(500);
    expect(fixed.interactiveDeliveredMs).toBeLessThan(legacy.interactiveDeliveredMs / 3);
  }, 15_000);
});
