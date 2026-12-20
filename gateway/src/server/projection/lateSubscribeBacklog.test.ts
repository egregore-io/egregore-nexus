import { createClient, type Client } from "@libsql/client";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { createServer, type Server, type Socket } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";

import {
  resetSharedDaemonPushConnectorForTests,
  sharedDaemonPushConnector,
} from "../agui/daemonPushRelay.mjs";
import { closeGatewayStore, getGatewayStore } from "../store/client";
import { bootstrapGatewayCutoverTestDb } from "../read/tests/sharedViewTestSchema";
import { getInMemoryProjectionCursor, readDurableProjectionCursor } from "./apply";
import type { ProjectionFrame } from "./consumer";
import {
  GatewayProjectionService,
  startGatewayProjectionService,
  stopGatewayProjectionService,
  type GatewayProjectionConnection,
} from "./service";

// T-995: the daemon already holds a projection backlog when the Gateway starts. It sends one
// batch per connection and sends the next only after that batch's ACK. The Gateway connects (and
// re-hellos for its hooks) before the projection service subscribes, so the first batch reaches the
// shared connection while it has no projection handler.

const EPOCH = "boot-t995";

function frameFor(seq: number): ProjectionFrame {
  return {
    t: "projection",
    event: {
      eventId: `message:m_${seq}`,
      daemonEpoch: EPOCH,
      seq,
      occurredAt: seq * 10,
      kind: "message.accepted",
      version: 1,
      payload: { messageId: `m_${seq}`, scope: "dm", body: `body ${seq}` },
    },
  };
}

function writeFramed(socket: Socket, value: unknown): void {
  const payload = Buffer.from(JSON.stringify(value), "utf8");
  const header = Buffer.alloc(4);
  header.writeUInt32BE(payload.length, 0);
  socket.write(Buffer.concat([header, payload]));
}

async function waitFor(predicate: () => boolean, timeoutMs = 3_000, label = "condition"): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
  throw new Error(`timed out waiting for ${label}`);
}

/** Minimal ACK-gated daemon: replays from the last ACK on every hello, one batch at a time. */
class BacklogDaemon {
  readonly hellos: Array<Record<string, unknown>> = [];
  readonly acks: number[] = [];
  readonly sentBatches: number[][] = [];
  acked = 0;
  private server?: Server;
  private readonly sockets = new Set<Socket>();

  constructor(private readonly total: number, private readonly batch: number) {}

  async listen(path: string): Promise<void> {
    this.server = createServer((socket) => {
      this.sockets.add(socket);
      socket.on("close", () => this.sockets.delete(socket));
      socket.on("error", () => {});
      let buffer = Buffer.alloc(0);
      socket.on("data", (chunk) => {
        buffer = Buffer.concat([buffer, chunk]);
        while (buffer.length >= 4) {
          const length = buffer.readUInt32BE(0);
          if (buffer.length < length + 4) return;
          const frame = JSON.parse(buffer.subarray(4, length + 4).toString("utf8"));
          buffer = buffer.subarray(length + 4);
          this.onFrame(frame, socket);
        }
      });
    });
    await new Promise<void>((resolve, reject) => {
      this.server!.once("error", reject);
      this.server!.listen(path, resolve);
    });
  }

  private onFrame(frame: Record<string, unknown>, socket: Socket): void {
    if (frame.t === "hello") {
      this.hellos.push(frame);
      writeFramed(socket, { t: "ready", version: 1, daemonBootId: EPOCH, resume: "store" });
      this.sendBatch(socket);
      return;
    }
    if (frame.t === "projection.ack") {
      const ack = frame.ack as { daemonEpoch: string; throughSeq: number };
      if (ack.daemonEpoch !== EPOCH) throw new Error("unexpected epoch");
      this.acks.push(ack.throughSeq);
      this.acked = Math.max(this.acked, ack.throughSeq);
      this.sendBatch(socket);
    }
  }

  private readonly sentThrough = new WeakMap<Socket, number>();

  private sendBatch(socket: Socket): void {
    // Like the daemon: never send past an unacknowledged batch on the same connection.
    if ((this.sentThrough.get(socket) ?? this.acked) > this.acked) return;
    const seqs: number[] = [];
    for (let seq = this.acked + 1; seq <= Math.min(this.total, this.acked + this.batch); seq++) seqs.push(seq);
    if (seqs.length === 0) return;
    this.sentThrough.set(socket, seqs.at(-1)!);
    this.sentBatches.push(seqs);
    for (const seq of seqs) writeFramed(socket, frameFor(seq));
  }

  async close(): Promise<void> {
    for (const socket of this.sockets) socket.destroy();
    await new Promise<void>((resolve) => this.server ? this.server.close(() => resolve()) : resolve());
  }
}

describe("projection backlog delivered before the projection subscriber exists", () => {
  const cleanups: Array<() => Promise<void> | void> = [];
  const previousHome = process.env.NEXUS_HOME;

  afterEach(async () => {
    for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
    resetSharedDaemonPushConnectorForTests();
    if (previousHome === undefined) delete process.env.NEXUS_HOME;
    else process.env.NEXUS_HOME = previousHome;
  });

  async function fixture(total: number, batch: number) {
    const dir = await mkdtemp(join(tmpdir(), "nx-t995-"));
    cleanups.push(() => rm(dir, { recursive: true, force: true }));
    const socketPath = join(dir, "s.sock");
    const daemon = new BacklogDaemon(total, batch);
    await daemon.listen(socketPath);
    cleanups.push(() => daemon.close());
    await writeFile(
      join(dir, "gateway-stream-endpoint.json"),
      JSON.stringify({ path: socketPath, token: "token", daemonBootId: EPOCH }),
    );
    process.env.NEXUS_HOME = dir;
    resetSharedDaemonPushConnectorForTests();
    const connection = sharedDaemonPushConnector()!;
    return { dir, daemon, connection };
  }

  async function testDb(dir: string): Promise<Client> {
    const db = createClient({ url: `file:${join(dir, "gateway.db")}` });
    cleanups.push(() => db.close());
    await bootstrapGatewayCutoverTestDb(db);
    return db;
  }

  it("Gateway started after the daemon has a backlog commits and ACKs every batch", async () => {
    const { dir, daemon, connection } = await fixture(5, 2);
    // Production order: hooks register (re-hello) and the stream is ready before projection subscribes.
    const unregisterHooks = connection.registerHooks!(
      { protocolVersion: 1, generation: "t995", events: ["before_send"] },
      async () => ({ action: "allow" }) as never,
    );
    cleanups.push(unregisterHooks);
    await connection.ready;
    // The first batch has already been written to the live socket with no projection handler.
    await waitFor(() => daemon.hellos.length >= 1 && daemon.sentBatches.length >= 1, 3_000, "first batch sent");
    await new Promise((resolve) => setTimeout(resolve, 50));
    expect(daemon.acks).toEqual([]);

    const db = await testDb(dir);
    const projectionConnection: GatewayProjectionConnection = {
      ready: connection.ready,
      subscribeProjections: (handlers) => connection.subscribeProjections!(handlers),
      ackProjection: (ack) => connection.ackProjection!(ack),
      resyncProjections: () => connection.resyncProjections?.(),
      close: () => undefined,
    };
    const service = new GatewayProjectionService(db, projectionConnection);
    cleanups.push(() => service.close());
    await service.start();

    await waitFor(() => daemon.acked === 5, 4_000, "daemon ACKed through seq 5");
    expect(getInMemoryProjectionCursor(db, "daemon")?.throughSeq).toBe(5);
    expect(daemon.acks).toEqual([1, 2, 3, 4, 5]);
    expect(service.status()).toMatchObject({ status: "ok", throughSeq: 5, daemonEpoch: EPOCH });
  });

  it("held frames reach a late subscriber once, in daemon order, before later live frames", async () => {
    const { daemon, connection } = await fixture(4, 2);
    await connection.ready;
    await waitFor(() => daemon.sentBatches.length >= 1, 3_000, "first batch sent");
    await new Promise((resolve) => setTimeout(resolve, 30));

    const seen: number[] = [];
    connection.subscribeProjections!({
      onFrame(frame) {
        const seq = (frame as ProjectionFrame & { event: { seq: number } }).event.seq;
        seen.push(seq);
        if (seq % 2 === 0) void connection.ackProjection!({ daemonEpoch: EPOCH, throughSeq: seq });
      },
      onError() {},
    });
    // Not delivered synchronously inside subscribeProjections.
    expect(seen).toEqual([]);
    await waitFor(() => seen.length === 4, 3_000, "four frames");
    expect(seen).toEqual([1, 2, 3, 4]);
    expect(daemon.hellos).toHaveLength(1);
  });

  it("an overflowing hold is discarded and replayed by the daemon from the last ACK", async () => {
    const total = 1_100; // above the 1024-frame hold
    const { daemon, connection } = await fixture(total, total);
    await connection.ready;
    await waitFor(() => daemon.sentBatches.length >= 1, 3_000, "backlog sent");
    await new Promise((resolve) => setTimeout(resolve, 100));
    expect(daemon.hellos).toHaveLength(1);

    const seen: number[] = [];
    connection.subscribeProjections!({
      onFrame(frame) {
        const seq = (frame as ProjectionFrame & { event: { seq: number } }).event.seq;
        seen.push(seq);
        if (seq === total) void connection.ackProjection!({ daemonEpoch: EPOCH, throughSeq: seq });
      },
      onError() {},
    });
    await waitFor(() => daemon.acked === total, 4_000, "replayed backlog ACKed");
    // Exactly one replay connection; no partial prefix or duplicate from the overflowed socket.
    expect(daemon.hellos).toHaveLength(2);
    expect(seen).toEqual(Array.from({ length: total }, (_, i) => i + 1));
  });
});

describe("Gateway starts before the daemon stream endpoint", () => {
  it("subscribes and settles the backlog after the daemon publishes its manifest", async () => {
    const dir = await mkdtemp(join(tmpdir(), "nx-t1004-"));
    const savedHome = process.env.NEXUS_HOME;
    const savedDb = process.env.NEXUS_GATEWAY_DB;
    const daemon = new BacklogDaemon(3, 2);
    try {
      process.env.NEXUS_HOME = dir;
      process.env.NEXUS_GATEWAY_DB = `file:${join(dir, "gateway.db")}`;
      await bootstrapGatewayCutoverTestDb(await getGatewayStore());
      expect(await startGatewayProjectionService({
        fetchDurableAgentIds: async () => [],
        reconcileIntervalMs: 0,
      })).toBeUndefined();
      const socketPath = join(dir, "s.sock");
      await daemon.listen(socketPath);
      await writeFile(join(dir, "gateway-stream-endpoint.json"), JSON.stringify({
        path: socketPath, token: "token", daemonBootId: EPOCH,
      }));

      await waitFor(() => daemon.acked === 3, 3_000, "late daemon backlog acknowledged");
      expect((await readDurableProjectionCursor(await getGatewayStore(), "daemon"))?.throughSeq).toBe(3);
      expect(daemon.acks).toEqual([1, 2, 3]);
      expect(daemon.hellos).toHaveLength(1);
    } finally {
      await stopGatewayProjectionService();
      resetSharedDaemonPushConnectorForTests();
      await closeGatewayStore();
      await daemon.close();
      if (savedHome === undefined) delete process.env.NEXUS_HOME;
      else process.env.NEXUS_HOME = savedHome;
      if (savedDb === undefined) delete process.env.NEXUS_GATEWAY_DB;
      else process.env.NEXUS_GATEWAY_DB = savedDb;
      await rm(dir, { recursive: true, force: true });
    }
  });
});
