import { createClient, type Client, type TransactionMode } from "@libsql/client";
import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";

import { removeTempPath } from "../../test/removeTempPath";
import { createGatewayStore } from "../store/client";
import { migrateGatewayStore } from "../store/migrations";
import { applyGatewayDurableTestSchema } from "../store/tests/durableTestSchema";
import { ThreadClient } from "../store/threadClient";
import { GatewayStoreConfigError, MAX_NODE_TIMER_DELAY_MS } from "../store/config";
import { AfterReceiptProcessor } from "../hooks/afterReceipt";
import {
  applyCanonicalProjection,
  getInMemoryProjectionGaps,
  getInMemoryProjectionQuarantine,
} from "./apply";
import type { ProjectionFrame } from "./consumer";
import { HotCacheStore } from "../recording/hotCacheSqlite";
import { GatewayProjectionService } from "./service";

function messageFrame(seq: number, overrides: Record<string, unknown> = {}): ProjectionFrame {
  return {
    t: "projection",
    event: {
      eventId: `message:m_${seq}`,
      daemonEpoch: "boot-1",
      seq,
      occurredAt: seq * 10,
      kind: "message.accepted",
      version: 1,
      payload: { messageId: `m_${seq}`, scope: "dm", body: `body ${seq}` },
      ...overrides,
    },
  };
}

async function waitFor(predicate: () => boolean | Promise<boolean>, timeoutMs = 2000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
  throw new Error("timed out waiting for projection condition");
}

describe("Gateway projection service", () => {
  const clients: ReturnType<typeof createClient>[] = [];
  const paths: string[] = [];
  const services: GatewayProjectionService[] = [];

  async function testDb() {
    const dbPath = join(tmpdir(), `nexus-gateway-service-${randomUUID()}.db`);
    const db = createClient({ url: `file:${dbPath}` });
    clients.push(db);
    paths.push(dbPath);
    await migrateGatewayStore(db);
    await applyGatewayDurableTestSchema(db);
    return db;
  }

  function trackService(service: GatewayProjectionService): GatewayProjectionService {
    services.push(service);
    return service;
  }

  afterEach(async () => {
    for (const service of services.splice(0)) {
      await service.close();
    }
    vi.useRealTimers();
    for (const client of clients.splice(0)) client.close();
    await Promise.all(paths.splice(0).map((dbPath) => removeTempPath(dbPath)));
  });

  it("owns one daemon projection subscription for the whole Gateway process", async () => {
    const db = await testDb();
    const unsubscribe = vi.fn();
    const subscribeProjections = vi.fn(() => unsubscribe);
    const service = trackService(new GatewayProjectionService(db, {
      ready: Promise.resolve(),
      subscribeProjections,
      ackProjection: vi.fn(async () => undefined),
      close: vi.fn(),
    }));
    await Promise.all([service.start(), service.start()]);
    expect(subscribeProjections).toHaveBeenCalledTimes(1);
    await service.close();
    expect(unsubscribe).toHaveBeenCalledTimes(1);
  });

  it("coalesces a burst of repeated identity and runtime projections into bounded commits", async () => {
    const db = await testDb();
    const batches = vi.spyOn(db, "batch");
    let receive!: (frame: ProjectionFrame) => void;
    const acks: number[] = [];
    const service = trackService(new GatewayProjectionService(db, {
      ready: Promise.resolve(), close() {},
      subscribeProjections(handlers) { receive = handlers.onFrame; return () => {}; },
      ackProjection({ throughSeq }) { acks.push(throughSeq); },
    }));
    await service.start();
    for (let seq = 1; seq <= 96; seq++) {
      receive(messageFrame(seq, seq % 2
        ? { kind: "identity.upserted", payload: { agentId: "a_one", name: "one" } }
        : { kind: "runtime.upserted", payload: { runtimeId: "r_one", agentId: "a_one", status: "running" } }));
    }
    await service.close();
    expect(acks).toEqual(Array.from({ length: 96 }, (_, i) => i + 1));
    expect((await db.execute("SELECT count(*) AS n FROM gateway_durable_events")).rows[0]?.n).toBe(0);
    expect(batches.mock.calls.length).toBeLessThan(12);
    expect(batches.mock.calls.length).toBeGreaterThan(1);
    expect(
      (await db.execute("SELECT last_seq FROM gateway_projection_cursors WHERE consumer_id = 'daemon'")).rows,
    ).toMatchObject([{ last_seq: 96 }]);
  });

  it("rolls back a bad descriptor batch and settles the good prefix before quarantining poison", async () => {
    const db = await testDb();
    let receive!: (frame: ProjectionFrame) => void;
    const acks: number[] = [];
    const service = trackService(new GatewayProjectionService(db, {
      ready: Promise.resolve(), close() {},
      subscribeProjections(handlers) { receive = handlers.onFrame; return () => {}; },
      ackProjection({ throughSeq }) { acks.push(throughSeq); },
    }));
    await service.start();
    for (let seq = 1; seq <= 6; seq++) {
      receive(messageFrame(seq, { kind: "identity.upserted", payload: seq === 4 ? {} : { agentId: "a_one", name: String(seq) } }));
    }
    await service.close();
    expect(acks).toEqual([1, 2, 3, 4, 5, 6]);
    expect(getInMemoryProjectionQuarantine(db).map((row) => row.seq)).toEqual([4]);
    expect(
      (await db.execute("SELECT last_seq FROM gateway_projection_cursors WHERE consumer_id = 'daemon'")).rows,
    ).toMatchObject([{ last_seq: 6 }]);
  });

  it("hands only newly applied accepted messages to the receipt processor before ACK", async () => {
    const db = await testDb();
    let onFrame: ((frame: ProjectionFrame) => void) | undefined;
    const receipt = vi.fn(async () => "completed" as const);
    const ackProjection = vi.fn(async () => undefined);
    const service = trackService(new GatewayProjectionService(db, {
      ready: Promise.resolve(),
      subscribeProjections: (handlers) => {
        onFrame = handlers.onFrame;
        return () => undefined;
      },
      ackProjection,
      close: vi.fn(),
    }, undefined, { afterReceipt: receipt }));
    await service.start();

    const event = {
      eventId: "message:m_service",
      daemonEpoch: "boot-1",
      seq: 1,
      occurredAt: 10,
      kind: "message.accepted" as const,
      version: 1,
      payload: { messageId: "m_service", scope: "dm", body: "hello" },
    };
    onFrame?.({ t: "projection", event });
    await service.close();

    expect(receipt).toHaveBeenCalledTimes(1);
    expect(ackProjection).toHaveBeenCalledAfter(receipt);
  });

  it("retries SQLITE_FULL with backoff without fake quarantine/gaps and applies N, N+1, N+2 exactly once on recovery", async () => {
    const db = await testDb();
    let onFrame: ((frame: ProjectionFrame) => void) | undefined;
    const acked: number[] = [];
    const receipts: string[] = [];
    let clock = 1_700_000_000_000;
    let remainingFailures = 2;
    const origBatch = db.batch.bind(db);
    vi.spyOn(db, "batch").mockImplementation((async (stmts, mode?: TransactionMode) => {
      if (mode === "write" && remainingFailures > 0) {
        remainingFailures -= 1;
        throw Object.assign(new Error("SQLITE_FULL: database or disk is full"), {
          code: "SQLITE_FULL",
        });
      }
      return origBatch(stmts, mode);
    }) as typeof db.batch);

    const service = trackService(new GatewayProjectionService(db, {
      ready: Promise.resolve(),
      subscribeProjections: (handlers) => {
        onFrame = handlers.onFrame;
        return () => undefined;
      },
      ackProjection: async (ack) => {
        acked.push(ack.throughSeq);
      },
      close: vi.fn(),
    }, undefined, {
      afterReceipt: async (event) => {
        receipts.push(event.eventId);
      },
      now: () => clock,
      retryInitialDelayMs: 10,
      retryMaxDelayMs: 40,
    }));
    await service.start();

    onFrame?.(messageFrame(1));
    await waitFor(() => service.status().status === "degraded");
    expect(service.status()).toMatchObject({
      status: "degraded",
      since: 1_700_000_000_000,
      throughSeq: null,
      daemonEpoch: null,
    });
    expect(service.status().lastError).toBe("sqlite_full");
    expect(service.status().consecutiveFailures).toBeGreaterThanOrEqual(1);

    // N+1 and N+2 arrive while degraded — must not write fake projection_gaps or drop.
    clock += 5;
    onFrame?.(messageFrame(2));
    onFrame?.(messageFrame(3));

    await waitFor(() => acked.length === 3);
    expect(acked).toEqual([1, 2, 3]);
    expect(receipts).toEqual(["message:m_1", "message:m_2", "message:m_3"]);
    expect(service.status()).toEqual({
      status: "ok",
      lastError: null,
      since: null,
      throughSeq: 3,
      daemonEpoch: "boot-1",
      consecutiveFailures: 0,
    });
    expect(getInMemoryProjectionQuarantine(db)).toHaveLength(0);
    expect(getInMemoryProjectionGaps(db)).toHaveLength(0);
    expect((await db.execute("SELECT daemon_epoch, last_seq FROM gateway_projection_cursors WHERE consumer_id = 'daemon'")).rows)
      .toMatchObject([{ daemon_epoch: "boot-1", last_seq: 3 }]);

    await service.close();
  });

  it("retries SQLITE_BUSY on N after N-1 committed, preserves throughSeq while degraded, and recovers cleanly", async () => {
    const db = await testDb();
    let onFrame: ((frame: ProjectionFrame) => void) | undefined;
    const acked: number[] = [];
    const receipts: string[] = [];
    let failOnSeq2 = true;
    const origBatch = db.batch.bind(db);
    vi.spyOn(db, "batch").mockImplementation((async (stmts, mode?: TransactionMode) => {
      if (mode === "write" && acked.length === 1 && failOnSeq2) {
        throw Object.assign(new Error("SQLITE_BUSY: database is locked"), {
          code: "SQLITE_BUSY",
        });
      }
      return origBatch(stmts, mode);
    }) as typeof db.batch);

    const service = trackService(new GatewayProjectionService(db, {
      ready: Promise.resolve(),
      subscribeProjections: (handlers) => {
        onFrame = handlers.onFrame;
        return () => undefined;
      },
      ackProjection: async (ack) => {
        acked.push(ack.throughSeq);
      },
      close: vi.fn(),
    }, undefined, {
      afterReceipt: async (event) => {
        receipts.push(event.eventId);
      },
      retryInitialDelayMs: 10,
      retryMaxDelayMs: 40,
    }));
    await service.start();

    onFrame?.(messageFrame(1));
    await waitFor(() => acked.length === 1);

    onFrame?.(messageFrame(2));
    await waitFor(() => service.status().status === "degraded");
    expect(service.status()).toMatchObject({
      status: "degraded",
      throughSeq: 1,
      daemonEpoch: "boot-1",
    });
    expect(service.status().lastError).toBe("sqlite_busy");

    onFrame?.(messageFrame(3));
    onFrame?.(messageFrame(4));
    failOnSeq2 = false;

    await waitFor(() => acked.length === 4);
    expect(acked).toEqual([1, 2, 3, 4]);
    expect(receipts).toEqual(["message:m_1", "message:m_2", "message:m_3", "message:m_4"]);
    expect(service.status()).toEqual({
      status: "ok",
      lastError: null,
      since: null,
      throughSeq: 4,
      daemonEpoch: "boot-1",
      consecutiveFailures: 0,
    });
    expect(getInMemoryProjectionQuarantine(db)).toHaveLength(0);
    expect(getInMemoryProjectionGaps(db)).toHaveLength(0);

    await service.close();
  });

  // batch7 live freeze (19:00:20): a frame past the cursor was recorded as a sequence gap and then
  // dropped with no ACK and no resync. The daemon's projection window waits for an ACK that never
  // comes, so both sides went idle with health "ok". A gap must request a replay, never end silently.
  it("requests a daemon resync on a sequence gap and stays degraded until the replay closes it", async () => {
    const db = await testDb();
    let receive!: (frame: ProjectionFrame) => void;
    const acks: number[] = [];
    let resyncs = 0;
    const service = trackService(new GatewayProjectionService(db, {
      ready: Promise.resolve(), close() {},
      subscribeProjections(handlers) { receive = handlers.onFrame; return () => {}; },
      ackProjection({ throughSeq }) { acks.push(throughSeq); },
      resyncProjections() {
        resyncs += 1;
        // The daemon replays its unacknowledged backlog from the last ACK (2) on reconnect.
        queueMicrotask(() => { receive(messageFrame(3)); receive(messageFrame(4)); });
      },
    }));
    await service.start();
    receive(messageFrame(1));
    receive(messageFrame(2));
    await waitFor(() => acks.includes(2));
    receive(messageFrame(4)); // seq 3 never arrived: a sequence gap
    await waitFor(() => resyncs > 0);
    await waitFor(() => acks.includes(4));
    expect(resyncs).toBe(1);
    expect(service.status()).toMatchObject({ status: "ok", throughSeq: 4 });
    expect((await db.execute("SELECT last_seq FROM gateway_projection_cursors WHERE consumer_id = 'daemon'")).rows[0]?.last_seq).toBe(4);
  });

  // T-1004 (local host, 25,705 gap rows): the daemon's backlog overflowed, so it declares the loss and
  // replays that same gap plus later events on every resync until the Gateway ACKs past the gap.
  it("recovers from a daemon-declared loss gap instead of resyncing forever", async () => {
    const db = await testDb();
    let receive!: (frame: ProjectionFrame) => void;
    const acks: number[] = [];
    let resyncs = 0;
    const lossGap: ProjectionFrame = {
      t: "projection.gap",
      gap: { daemonEpoch: "boot-1", afterSeq: 2, throughSeq: 5, reason: "backlog_overflow" },
    };
    const replay = () => { receive(lossGap); receive(messageFrame(6)); receive(messageFrame(7)); };
    const service = trackService(new GatewayProjectionService(db, {
      ready: Promise.resolve(), close() {},
      subscribeProjections(handlers) { receive = handlers.onFrame; return () => {}; },
      ackProjection({ throughSeq }) { acks.push(throughSeq); },
      resyncProjections() {
        resyncs += 1;
        if (resyncs < 50) queueMicrotask(replay);
      },
    }));
    await service.start();
    receive(messageFrame(1));
    receive(messageFrame(2));
    await waitFor(() => acks.includes(2));
    replay();
    await waitFor(() => acks.includes(7));
    expect(resyncs).toBe(0);
    expect(acks).toContain(5);
    expect(service.status()).toMatchObject({ status: "ok", throughSeq: 7 });
    expect(getInMemoryProjectionGaps(db)).toHaveLength(1);
  });

  it("reports a stalled projection plainly while a sequence gap is unresolved", async () => {
    const db = await testDb();
    let receive!: (frame: ProjectionFrame) => void;
    const service = trackService(new GatewayProjectionService(db, {
      ready: Promise.resolve(), close() {},
      subscribeProjections(handlers) { receive = handlers.onFrame; return () => {}; },
      ackProjection() {},
      resyncProjections() {},
    }));
    await service.start();
    receive(messageFrame(1));
    await waitFor(() => service.status().throughSeq === 1);
    receive(messageFrame(3));
    await waitFor(() => service.status().status === "degraded");
    expect(service.status()).toMatchObject({ lastError: "projection_stalled", throughSeq: 1 });
  });

  it("reports degraded while a sequence gap is unresolved", async () => {
    const db = await testDb();
    let receive!: (frame: ProjectionFrame) => void;
    const service = trackService(new GatewayProjectionService(db, {
      ready: Promise.resolve(), close() {},
      subscribeProjections(handlers) { receive = handlers.onFrame; return () => {}; },
      ackProjection() {},
      resyncProjections() {}, // replay has not arrived yet
    }));
    await service.start();
    receive(messageFrame(1));
    await waitFor(() => service.status().throughSeq === 1);
    receive(messageFrame(3));
    await waitFor(() => service.status().status === "degraded");
    expect(service.status()).toMatchObject({ status: "degraded", throughSeq: 1 });
  });

  it("triggers resyncProjections when degraded queue overflows and replays from cursor with zero gaps", async () => {
    const db = await testDb();
    let onFrame: ((frame: ProjectionFrame) => void) | undefined;
    const acked: number[] = [];
    const receipts: string[] = [];
    let failWrites = true;
    const origBatch = db.batch.bind(db);
    vi.spyOn(db, "batch").mockImplementation((async (stmts, mode?: TransactionMode) => {
      if (mode === "write" && failWrites) {
        throw Object.assign(new Error("SQLITE_FULL: database or disk is full"), {
          code: "SQLITE_FULL",
        });
      }
      return origBatch(stmts, mode);
    }) as typeof db.batch);

    const allEvents = [messageFrame(1), messageFrame(2), messageFrame(3)];
    const resyncProjections = vi.fn(() => {
      const throughSeq = acked.length > 0 ? Math.max(...acked) : 0;
      for (const frame of allEvents) {
        if (frame.t === "projection" && frame.event.seq > throughSeq) {
          queueMicrotask(() => onFrame?.(frame));
        }
      }
    });

    const service = trackService(new GatewayProjectionService(db, {
      ready: Promise.resolve(),
      subscribeProjections: (handlers) => {
        onFrame = handlers.onFrame;
        return () => undefined;
      },
      ackProjection: async (ack) => {
        acked.push(ack.throughSeq);
      },
      resyncProjections,
      close: vi.fn(),
    }, undefined, {
      afterReceipt: async (event) => {
        receipts.push(event.eventId);
      },
      retryInitialDelayMs: 10,
      retryMaxDelayMs: 40,
      maxPendingFrames: 2,
    }));
    await service.start();

    onFrame?.(allEvents[0]!);
    await waitFor(() => service.status().status === "degraded");

    // Overflow maxPendingFrames (2): N+1 fills slot 2 and N+2 overflows -> must trigger resync on recovery.
    onFrame?.(allEvents[1]!);
    onFrame?.(allEvents[2]!);
    failWrites = false;

    await waitFor(() => service.status().throughSeq === 3 && service.status().status === "ok");
    expect(resyncProjections).toHaveBeenCalledTimes(1);
    expect(receipts).toEqual(["message:m_1", "message:m_2", "message:m_3"]);
    expect(getInMemoryProjectionQuarantine(db)).toHaveLength(0);
    expect(getInMemoryProjectionGaps(db)).toHaveLength(0);

    await service.close();
  });

  it("still quarantines genuinely malformed domain events and records sequence gaps as degraded", async () => {
    const db = await testDb();
    let onFrame: ((frame: ProjectionFrame) => void) | undefined;
    const acked: number[] = [];
    const service = trackService(new GatewayProjectionService(db, {
      ready: Promise.resolve(),
      subscribeProjections: (handlers) => {
        onFrame = handlers.onFrame;
        return () => undefined;
      },
      ackProjection: async (ack) => {
        acked.push(ack.throughSeq);
      },
      close: vi.fn(),
    }));
    await service.start();

    // Malformed domain payload -> quarantined and settled cleanly.
    onFrame?.(messageFrame(1, { payload: { messageId: "missing_body" } }));
    // Sequence gap (seq 3 when cursor is 1) -> recorded in projection_gaps. Since the batch7 freeze
    // (a silent gap deadlocked the daemon's ACK window) a gap is degraded until a replay closes it;
    // this fixture's connection has no resync, so it stays degraded.
    onFrame?.(messageFrame(3));
    await waitFor(() => acked.length === 1);
    await waitFor(() => service.status().status === "degraded");
    await service.close();

    expect(service.status()).toMatchObject({
      status: "degraded",
      lastError: "projection_stalled",
      throughSeq: 1,
    });
    expect(getInMemoryProjectionQuarantine(db))
      .toMatchObject([{ eventId: "message:m_1" }]);
    expect(getInMemoryProjectionGaps(db))
      .toMatchObject([{ reason: "sequence_gap" }]);
  });

  it("cancels active retry backoff timers cleanly on close() with zero leaked handles", async () => {
    const db = await testDb();
    vi.useFakeTimers();
    let onFrame: ((frame: ProjectionFrame) => void) | undefined;
    let attempts = 0;
    vi.spyOn(db, "batch").mockImplementation(async () => {
      attempts += 1;
      throw Object.assign(new Error("SQLITE_FULL: database or disk is full"), {
        code: "SQLITE_FULL",
      });
    });

    const service = trackService(new GatewayProjectionService(db, {
      ready: Promise.resolve(),
      subscribeProjections: (handlers) => {
        onFrame = handlers.onFrame;
        return () => undefined;
      },
      ackProjection: vi.fn(async () => undefined),
      close: vi.fn(),
    }, undefined, {
      retryInitialDelayMs: 250,
      retryMaxDelayMs: 15_000,
    }));
    await service.start();

    onFrame?.(messageFrame(1));
    await vi.waitFor(() => expect(service.status().status).toBe("degraded"));
    expect(attempts).toBe(1);
    expect(vi.getTimerCount()).toBe(1);

    await service.close();
    expect(vi.getTimerCount()).toBe(0);

    await vi.advanceTimersByTimeAsync(60_000);
    expect(attempts).toBe(1);
  });

  it("retries unfinished post-commit afterReceipt and changeBus wakes before ACKing, while preserving once-only on lost ACK", async () => {
    const db = await testDb();
    let onFrame: ((frame: ProjectionFrame) => void) | undefined;
    const acked: number[] = [];
    const receipts: string[] = [];
    const wakes: string[] = [];
    let failReceiptOnce = true;
    let failAckOnce = true;

    const service = trackService(new GatewayProjectionService(db, {
      ready: Promise.resolve(),
      subscribeProjections: (handlers) => {
        onFrame = handlers.onFrame;
        return () => undefined;
      },
      ackProjection: async (ack) => {
        if (ack.throughSeq === 2 && failAckOnce) {
          failAckOnce = false;
          throw Object.assign(new Error("transport ack drop"), { code: "EIO" });
        }
        acked.push(ack.throughSeq);
      },
      close: vi.fn(),
    }, {
      publish: (key: string) => {
        wakes.push(key);
      },
    } as never, {
      afterReceipt: async (event) => {
        if (event.seq === 1 && failReceiptOnce) {
          failReceiptOnce = false;
          throw Object.assign(new Error("SQLITE_BUSY: database is locked"), {
            code: "SQLITE_BUSY",
          });
        }
        receipts.push(event.eventId);
      },
      retryInitialDelayMs: 10,
      retryMaxDelayMs: 40,
    }));
    await service.start();

    // Seq 1: canonical commits, afterReceipt throws once -> must NOT ACK until retry finishes receipt + wakes.
    onFrame?.(messageFrame(1, {
      payload: {
        messageId: "m_1",
        scope: "dm",
        fromName: "alpha",
        toName: "ben",
        body: "body 1",
      },
    }));
    await waitFor(() => acked.includes(1));
    expect(receipts).toEqual(["message:m_1"]);
    expect(wakes).toContain("dm-name:alpha");
    expect(wakes).toContain("dm-name:ben");
    expect(wakes).not.toContain("runtime-snapshots");
    expect(service.status().status).toBe("ok");

    // Seq 2: afterReceipt succeeds, then ACK fails once -> retry ACKs without re-running afterReceipt (once-only).
    onFrame?.(messageFrame(2));
    await waitFor(() => acked.includes(2));
    expect(receipts).toEqual(["message:m_1", "message:m_2"]);
    expect(acked).toEqual([1, 2]);
    expect(service.status().status).toBe("ok");

    await service.close();
  });

  it("real AfterReceiptProcessor: recovers when INSERT INTO hook_pipeline_evaluations fails SQLITE_FULL before claim", async () => {
    const { AfterReceiptProcessor } = await import("../hooks/afterReceipt");
    const db = await testDb();
    let onFrame: ((frame: ProjectionFrame) => void) | undefined;
    const acked: number[] = [];
    const merged: string[] = [];
    let failEvalInsertOnce = true;

    const origExecute = db.execute.bind(db);
    vi.spyOn(db, "execute").mockImplementation((async (...args: Parameters<Client["execute"]>) => {
      const first = args[0] as string | { sql?: string } | undefined;
      const sql = typeof first === "string" ? first : (first?.sql ?? "");
      if (failEvalInsertOnce && sql.includes("INSERT INTO gateway_hook_pipeline_evaluations")) {
        failEvalInsertOnce = false;
        throw Object.assign(new Error("SQLITE_FULL: database or disk is full"), {
          code: "SQLITE_FULL",
        });
      }
      return origExecute(...args);
    }) as typeof db.execute);

    const processor = new AfterReceiptProcessor(db, {
      execute: async (req) => ({
        invocationId: req.invocationId,
        metadata: { hookVerified: true },
        executedBy: [],
      }),
      mergeDaemon: async (req) => {
        merged.push(req.messageId);
      },
      retryInitialDelayMs: 10,
      retryMaxDelayMs: 40,
    });

    const service = trackService(new GatewayProjectionService(db, {
      ready: Promise.resolve(),
      subscribeProjections: (handlers) => {
        onFrame = handlers.onFrame;
        return () => undefined;
      },
      ackProjection: async (ack) => {
        acked.push(ack.throughSeq);
      },
      close: vi.fn(),
    }, undefined, {
      afterReceipt: (event) => processor.accept(event),
      retryInitialDelayMs: 10,
      retryMaxDelayMs: 40,
    }));

    try {
      await service.start();
      onFrame?.(messageFrame(1, {
        payload: {
          messageId: "m_1",
          scope: "dm",
          fromName: "alpha",
          body: "body 1",
          provenance: { toName: "ben" },
        },
      }));
      await waitFor(() => acked.includes(1));
      expect(merged).toEqual(["m_1"]);
      const completionRows = await db.execute(
        "SELECT message_id, state FROM gateway_hook_receipt_completion WHERE message_id = 'm_1'",
      );
      expect(completionRows.rows).toMatchObject([{ message_id: "m_1", state: "completed" }]);
      expect(service.status().status).toBe("ok");
    } finally {
      await service.close();
      await processor.close();
    }
  });

  it("enforces maxPendingFrames even on the initial unclassified burst before first write rejects", async () => {
    const db = await testDb();
    let onFrame: ((frame: ProjectionFrame) => void) | undefined;
    const acked: number[] = [];
    const resyncs: number[] = [];
    let failFirst = true;
    const origBatch = db.batch.bind(db);
    vi.spyOn(db, "batch").mockImplementation((async (stmts, mode?: TransactionMode) => {
      if (mode === "write" && failFirst) {
        failFirst = false;
        throw Object.assign(new Error("SQLITE_FULL: database or disk is full"), {
          code: "SQLITE_FULL",
        });
      }
      return origBatch(stmts, mode);
    }) as typeof db.batch);

    const service = trackService(new GatewayProjectionService(db, {
      ready: Promise.resolve(),
      subscribeProjections: (handlers) => {
        onFrame = handlers.onFrame;
        return () => undefined;
      },
      ackProjection: async (ack) => {
        acked.push(ack.throughSeq);
      },
      resyncProjections: () => {
        resyncs.push(acked.length);
      },
      close: vi.fn(),
    }, undefined, {
      maxPendingFrames: 2,
      retryInitialDelayMs: 10,
      retryMaxDelayMs: 40,
    }));
    await service.start();

    for (let seq = 1; seq <= 5; seq += 1) {
      onFrame?.(messageFrame(seq));
    }

    await waitFor(() => resyncs.length === 1);
    expect(acked).toEqual([1, 2]);
    expect(getInMemoryProjectionGaps(db)).toHaveLength(0);
    await service.close();
  });

  it("does not silently drop a queued sequence collision with a different eventId", async () => {
    const db = await testDb();
    let onFrame: ((frame: ProjectionFrame) => void) | undefined;
    const acked: number[] = [];
    let failFirst = true;
    const origBatch = db.batch.bind(db);
    vi.spyOn(db, "batch").mockImplementation((async (stmts, mode?: TransactionMode) => {
      if (mode === "write" && failFirst) {
        failFirst = false;
        throw Object.assign(new Error("SQLITE_FULL: database or disk is full"), {
          code: "SQLITE_FULL",
        });
      }
      return origBatch(stmts, mode);
    }) as typeof db.batch);

    const service = trackService(new GatewayProjectionService(db, {
      ready: Promise.resolve(),
      subscribeProjections: (handlers) => {
        onFrame = handlers.onFrame;
        return () => undefined;
      },
      ackProjection: async (ack) => {
        acked.push(ack.throughSeq);
      },
      close: vi.fn(),
    }, undefined, {
      retryInitialDelayMs: 10,
      retryMaxDelayMs: 40,
    }));
    await service.start();

    onFrame?.(messageFrame(1, { eventId: "message:m_1_original" }));
    await waitFor(() => service.status().status === "degraded");
    onFrame?.(messageFrame(1, { eventId: "message:m_1_conflict" }));

    await waitFor(() => acked.length === 2);
    expect(acked).toEqual([1, 1]);
    await service.close();
  });

  it("quarantines unknown kinds or constraint errors containing SQLITE_FULL/BUSY instead of retrying forever", async () => {
    const db = await testDb();
    let onFrame: ((frame: ProjectionFrame) => void) | undefined;
    const acked: number[] = [];
    const service = trackService(new GatewayProjectionService(db, {
      ready: Promise.resolve(),
      subscribeProjections: (handlers) => {
        onFrame = handlers.onFrame;
        return () => undefined;
      },
      ackProjection: async (ack) => {
        acked.push(ack.throughSeq);
      },
      close: vi.fn(),
    }, undefined, {
      retryInitialDelayMs: 10,
      retryMaxDelayMs: 40,
    }));
    await service.start();

    onFrame?.(messageFrame(1, {
      eventId: "poison:1",
      kind: "unsupported.SQLITE_FULL",
    }));
    onFrame?.(messageFrame(2));

    await waitFor(() => acked.length === 2);
    expect(acked).toEqual([1, 2]);
    expect(service.status().status).toBe("ok");
    expect(getInMemoryProjectionQuarantine(db))
      .toMatchObject([{ eventId: "poison:1" }]);
    await service.close();
  });

  it("exposes only short error class in status and writes bounded secret-free diagnostics to stderr", async () => {
    const db = await testDb();
    let onFrame: ((frame: ProjectionFrame) => void) | undefined;
    const stderrLines: string[] = [];
    const stderrSpy = vi.spyOn(process.stderr, "write").mockImplementation(((chunk: unknown) => {
      stderrLines.push(String(chunk));
      return true;
    }) as typeof process.stderr.write);

    const secretBody = "SECRET_BODY_SENTINEL_991";
    const secretCred = "Bearer sk_live_SECRET_CRED_SENTINEL_992";
    let failOnce = true;
    const origBatch = db.batch.bind(db);
    vi.spyOn(db, "batch").mockImplementation((async (stmts, mode?: TransactionMode) => {
      if (mode === "write" && failOnce) {
        failOnce = false;
        throw Object.assign(
          new Error(
            `SQLITE_FULL at /home/op/.nexus/gateway.db running INSERT INTO bus_messages VALUES ('${secretBody}') ${secretCred} ${"x".repeat(2500)}`,
          ),
          { code: "SQLITE_FULL" },
        );
      }
      return origBatch(stmts, mode);
    }) as typeof db.batch);

    const service = trackService(new GatewayProjectionService(db, {
      ready: Promise.resolve(),
      subscribeProjections: (handlers) => {
        onFrame = handlers.onFrame;
        return () => undefined;
      },
      ackProjection: vi.fn(async () => undefined),
      close: vi.fn(),
    }, undefined, {
      retryInitialDelayMs: 10,
      retryMaxDelayMs: 40,
    }));

    try {
      await service.start();
      onFrame?.(messageFrame(1, {
        payload: {
          messageId: "m_1",
          scope: "dm",
          fromName: "alpha",
          body: "body 1",
          provenance: { toName: "ben" },
        },
      }));
      await waitFor(() => service.status().status === "degraded");
      expect(service.status().lastError).toBe("sqlite_full");
      const statusJson = JSON.stringify(service.status());
      expect(statusJson).not.toContain(secretBody);
      expect(statusJson).not.toContain("SECRET_CRED_SENTINEL_992");
      expect(statusJson).not.toContain("/home/op/.nexus/gateway.db");

      expect(stderrLines.length).toBeGreaterThanOrEqual(1);
      for (const line of stderrLines) {
        expect(line.length).toBeLessThanOrEqual(360);
        expect(line).not.toContain(secretBody);
        expect(line).not.toContain("SECRET_CRED_SENTINEL_992");
        expect(line).not.toContain("/home/op/.nexus/gateway.db");
      }
      await waitFor(() => service.status().status === "ok");
    } finally {
      stderrSpy.mockRestore();
      await service.close();
    }
  });

  it("N1: completes afterReceipt and wakes when real tx.commit commits then throws SQLITE_IOERR", async () => {
    const db = await testDb();
    let onFrame: ((frame: ProjectionFrame) => void) | undefined;
    const acked: number[] = [];
    const receipts: string[] = [];
    const wakes: string[] = [];
    let throwAfterRealCommitOnce = true;

    const origBatch = db.batch.bind(db);
    vi.spyOn(db, "batch").mockImplementation((async (stmts, mode?: TransactionMode) => {
      const res = await origBatch(stmts, mode);
      if (mode === "write" && throwAfterRealCommitOnce) {
        throwAfterRealCommitOnce = false;
        throw Object.assign(new Error("SQLITE_IOERR: ambiguous post-commit I/O error"), {
          code: "SQLITE_IOERR",
        });
      }
      return res;
    }) as typeof db.batch);

    const service = trackService(new GatewayProjectionService(db, {
      ready: Promise.resolve(),
      subscribeProjections: (handlers) => {
        onFrame = handlers.onFrame;
        return () => undefined;
      },
      ackProjection: async (ack) => {
        acked.push(ack.throughSeq);
      },
      close: vi.fn(),
    }, {
      publish: (key: string) => {
        wakes.push(key);
      },
    } as never, {
      afterReceipt: async (event) => {
        receipts.push(event.eventId);
      },
      retryInitialDelayMs: 10,
      retryMaxDelayMs: 40,
    }));

    await service.start();
    onFrame?.(messageFrame(1, {
      payload: {
        messageId: "m_1",
        scope: "dm",
        fromName: "alpha",
        toName: "ben",
        body: "body 1",
      },
    }));
    await waitFor(() => acked.includes(1));

    expect(acked).toEqual([1]);
    expect(receipts).toEqual(["message:m_1"]);
    expect(wakes).toContain("dm-name:alpha");
    expect(wakes).toContain("dm-name:ben");
    expect(wakes).not.toContain("runtime-snapshots");
    expect(service.status().status).toBe("ok");
    await service.close();
  });

  it("Fault #2: non-transient afterReceipt error still wakes changeBus, logs real error, keeps status degraded, and never stalls subsequent frames", async () => {
    const db = await testDb();
    let onFrame: ((frame: ProjectionFrame) => void) | undefined;
    const acked: number[] = [];
    const wakes: string[] = [];
    const stderrLines: string[] = [];
    const stderrSpy = vi.spyOn(process.stderr, "write").mockImplementation(((chunk: unknown) => {
      stderrLines.push(String(chunk));
      return true;
    }) as typeof process.stderr.write);

    const service = trackService(new GatewayProjectionService(db, {
      ready: Promise.resolve(),
      subscribeProjections: (handlers) => {
        onFrame = handlers.onFrame;
        return () => undefined;
      },
      ackProjection: async (ack) => {
        acked.push(ack.throughSeq);
      },
      close: vi.fn(),
    }, {
      publish: (key: string) => {
        wakes.push(key);
      },
    } as never, {
      afterReceipt: async (event) => {
        if (event.seq === 1) {
          throw Object.assign(new TypeError("bad hook row SECRET_LEAK_99"), {
            code: "SQLITE_CONSTRAINT_FOREIGNKEY",
          });
        }
      },
      retryInitialDelayMs: 5,
      retryMaxDelayMs: 20,
    }));

    try {
      await service.start();
      onFrame?.(messageFrame(1, {
        payload: { messageId: "m_1", scope: "dm", fromName: "alpha", toName: "ben", body: "body 1" },
      }));
      onFrame?.(messageFrame(2));
      onFrame?.(messageFrame(3));

      await waitFor(() => acked.length === 3);
      expect(acked).toEqual([1, 2, 3]);
      expect(wakes).not.toContain("runtime-snapshots");
      expect(wakes).toContain("dm-name:alpha");
      expect(wakes).toContain("dm-name:ben");
      // Status MUST remain visibly degraded (never falsely claiming "ok") when a non-transient afterCommit failed!
      expect(service.status()).toMatchObject({
        status: "degraded",
        lastError: "projection_error",
        throughSeq: 3,
      });
      expect(service.diagnostics().skippedAfterCommit).toBe(1);
      expect(getInMemoryProjectionQuarantine(db)).toHaveLength(0);

      const joined = stderrLines.join("");
      expect(joined).toContain("op=afterCommit");
      expect(joined).toContain("errName=TypeError");
      expect(joined).toContain("rawCode=SQLITE_CONSTRAINT_FOREIGNKEY");
      expect(joined).not.toContain("SECRET_LEAK_99");
    } finally {
      stderrSpy.mockRestore();
      await service.close();
    }
  });

  it("real AfterReceiptProcessor transient SQLITE_BUSY past old cap never ACKs or drops obligation, wakes UI, and admits on recovery", async () => {
    const { AfterReceiptProcessor } = await import("../hooks/afterReceipt");
    const db = await testDb();
    let blockEvalInsert = true;
    const proxy = new Proxy(db, {
      get(target, prop, receiver) {
        if (prop === "execute") {
          return async (...args: Parameters<Client["execute"]>) => {
            const first = args[0] as string | { sql?: string } | undefined;
            const sql = typeof first === "string" ? first : (first?.sql ?? "");
            if (blockEvalInsert && sql.includes("INSERT INTO gateway_hook_pipeline_evaluations")) {
              throw Object.assign(new Error("database is locked"), { code: "SQLITE_BUSY" });
            }
            return target.execute(...args);
          };
        }
        const value = Reflect.get(target, prop, receiver);
        return typeof value === "function" ? value.bind(target) : value;
      },
    });
    const execute = vi.fn(async (req: { invocationId: string }) => ({
      invocationId: req.invocationId,
      metadata: { admittedAfterRecovery: true },
      executedBy: [],
    }));
    const processor = new AfterReceiptProcessor(proxy, {
      execute,
      mergeDaemon: async () => undefined,
      retryInitialDelayMs: 60_000,
      retryMaxDelayMs: 60_000,
    });
    let onFrame: ((frame: ProjectionFrame) => void) | undefined;
    const acked: number[] = [];
    const wakes: string[] = [];
    const service = trackService(new GatewayProjectionService(db, {
      ready: Promise.resolve(),
      subscribeProjections: (handlers) => {
        onFrame = handlers.onFrame;
        return () => undefined;
      },
      ackProjection: async (ack) => {
        acked.push(ack.throughSeq);
      },
      close: vi.fn(),
    }, {
      publish: (key: string) => {
        wakes.push(key);
      },
    } as never, {
      afterReceipt: (event) => processor.accept(event),
      retryInitialDelayMs: 2,
      retryMaxDelayMs: 5,
      maxPostCommitRetries: 1,
      maxFrameRetries: 2,
    }));

    const frame1 = messageFrame(1, {
      payload: {
        messageId: "m_1",
        scope: "dm",
        fromName: "sender",
        toName: "recipient",
        body: "hello",
        provenance: { toName: "recipient" },
        createdAt: 1,
      },
    });
    try {
      await service.start();
      onFrame?.(frame1);
      // Let retries run well past old maxPostCommitRetries=1 and maxFrameRetries=2.
      await waitFor(() => service.status().consecutiveFailures >= 5);

      // Canonical message committed and UI wake fired, but ZERO ACKs, ZERO skippedAfterCommit, status degraded!
      expect(wakes).toContain("dm-name:sender");
      expect(wakes).toContain("dm-name:recipient");
      expect(wakes).not.toContain("runtime-snapshots");
      expect(acked).toEqual([]);
      expect(service.status().status).toBe("degraded");
      expect(service.status().lastError).toBe("sqlite_busy");
      expect(service.diagnostics().skippedAfterCommit).toBe(0);
      expect(service.diagnostics().pendingAfterCommit).toBe(1);
      expect(execute).toHaveBeenCalledTimes(0);

      // Unblock storage: backoff retry durably admits evaluation + receipt, executes hook once, ACKs once, returns ok.
      blockEvalInsert = false;
      await waitFor(() => acked.includes(1) && service.status().status === "ok");
      expect(acked).toEqual([1]);
      expect(execute).toHaveBeenCalledTimes(1);
      expect((await db.execute("SELECT * FROM gateway_hook_pipeline_evaluations")).rows).toHaveLength(1);
      expect((await db.execute("SELECT state FROM gateway_hook_receipt_completion")).rows).toMatchObject([
        { state: "completed" },
      ]);
      expect(service.diagnostics().skippedAfterCommit).toBe(0);
      expect(service.diagnostics().pendingAfterCommit).toBe(0);
    } finally {
      await service.close();
      await processor.close();
    }
  });

  it("canonical SQLITE_BUSY past old maxFrameRetries never discards head frame or manufactures false gaps and recovers N, N+1, N+2 in order", async () => {
    const db = await testDb();
    let blockWrites = true;
    const origBatch = db.batch.bind(db);
    vi.spyOn(db, "batch").mockImplementation((async (stmts, mode?: TransactionMode) => {
      if (blockWrites && mode === "write") {
        throw Object.assign(new Error("database is locked"), { code: "SQLITE_BUSY" });
      }
      return origBatch(stmts, mode);
    }) as typeof db.batch);

    let onFrame: ((frame: ProjectionFrame) => void) | undefined;
    const acked: number[] = [];
    const resync = vi.fn();
    const service = trackService(new GatewayProjectionService(db, {
      ready: Promise.resolve(),
      subscribeProjections: (handlers) => {
        onFrame = handlers.onFrame;
        return () => undefined;
      },
      ackProjection: async (ack) => {
        acked.push(ack.throughSeq);
      },
      resyncProjections: resync,
      close: vi.fn(),
    }, undefined, {
      retryInitialDelayMs: 2,
      retryMaxDelayMs: 5,
      maxFrameRetries: 2,
    }));

    try {
      await service.start();
      onFrame?.(messageFrame(1));
      onFrame?.(messageFrame(2));
      // Wait well past old maxFrameRetries=2.
      await waitFor(() => service.status().consecutiveFailures >= 6);

      // Must NOT discard N=1, must NOT ACK uncommitted data, must NOT record false gaps, must remain degraded!
      expect(service.status().status).toBe("degraded");
      expect(service.status().lastError).toBe("sqlite_busy");
      expect(service.diagnostics().skippedFrames).toBe(0);
      expect(acked).toEqual([]);
      expect(getInMemoryProjectionGaps(db)).toHaveLength(0);
      expect(getInMemoryProjectionQuarantine(db)).toHaveLength(0);

      // Restore storage and enqueue N+2: all three apply exactly once in order with zero gaps!
      blockWrites = false;
      onFrame?.(messageFrame(3));
      await waitFor(() => acked.length === 3 && service.status().status === "ok");

      expect(acked).toEqual([1, 2, 3]);
      expect(getInMemoryProjectionGaps(db)).toHaveLength(0);
      expect(getInMemoryProjectionQuarantine(db)).toHaveLength(0);
      expect(service.diagnostics().skippedFrames).toBe(0);
      expect(resync).not.toHaveBeenCalled();
    } finally {
      await service.close();
    }
  });

  it("Fault #2: persistent transient ackProjection failure skips ACK after bounded retries and clears degraded once a later cumulative ACK succeeds", async () => {
    const db = await testDb();
    let onFrame: ((frame: ProjectionFrame) => void) | undefined;
    const acked: number[] = [];
    const stderrLines: string[] = [];
    const stderrSpy = vi.spyOn(process.stderr, "write").mockImplementation(((chunk: unknown) => {
      stderrLines.push(String(chunk));
      return true;
    }) as typeof process.stderr.write);

    const service = trackService(new GatewayProjectionService(db, {
      ready: Promise.resolve(),
      subscribeProjections: (handlers) => {
        onFrame = handlers.onFrame;
        return () => undefined;
      },
      ackProjection: async (ack) => {
        if (ack.throughSeq === 2) {
          throw Object.assign(new Error("transport broken"), { code: "EPIPE" });
        }
        acked.push(ack.throughSeq);
      },
      close: vi.fn(),
    }, undefined, {
      maxAckRetries: 2,
      retryInitialDelayMs: 5,
      retryMaxDelayMs: 10,
    }));

    try {
      await service.start();
      onFrame?.(messageFrame(1));
      onFrame?.(messageFrame(2));
      await waitFor(() => service.diagnostics().skippedAck === 1);
      // While seq 2 is the unacked tail, status remains degraded.
      expect(service.status().status).toBe("degraded");

      // Seq 3 commits and cumulatively ACKs throughSeq=3, superseding seq 2 and restoring ok!
      onFrame?.(messageFrame(3));
      await waitFor(() => acked.includes(3) && service.status().status === "ok");
      expect(acked).toEqual([1, 3]);
      expect(service.diagnostics().skippedAck).toBe(1);
      expect(stderrLines.join("")).toContain("op=transport.ack");
    } finally {
      stderrSpy.mockRestore();
      await service.close();
    }
  });

  it("durable admission obligation survives clean service+processor replacement after SQLITE_BUSY and recovers exactly once both autonomously and on replay", async () => {
    const { AfterReceiptProcessor } = await import("../hooks/afterReceipt");
    const db = await testDb();
    let blockEvalInsert = true;
    const makeProxy = () => new Proxy(db, {
      get(target, prop, receiver) {
        if (prop === "execute") {
          return async (...args: Parameters<Client["execute"]>) => {
            const first = args[0] as string | { sql?: string } | undefined;
            const sql = typeof first === "string" ? first : (first?.sql ?? "");
            if (blockEvalInsert && sql.includes("INSERT INTO gateway_hook_pipeline_evaluations")) {
              throw Object.assign(new Error("database is locked"), { code: "SQLITE_BUSY" });
            }
            return target.execute(...args);
          };
        }
        const value = Reflect.get(target, prop, receiver);
        return typeof value === "function" ? value.bind(target) : value;
      },
    });

    const execute = vi.fn(async (req: { invocationId: string }) => ({
      invocationId: req.invocationId,
      metadata: { recoveredAcrossReplacement: true },
      executedBy: [],
    }));
    const frame1 = messageFrame(1, {
      payload: {
        messageId: "m_1",
        scope: "dm",
        fromName: "sender",
        toName: "recipient",
        body: "durable ownership",
        provenance: { toName: "recipient" },
        createdAt: 1,
      },
    });

    let onFrame1: ((frame: ProjectionFrame) => void) | undefined;
    const acks1: number[] = [];
    const p1 = new AfterReceiptProcessor(makeProxy(), {
      execute,
      mergeDaemon: async () => undefined,
      retryInitialDelayMs: 60_000,
      retryMaxDelayMs: 60_000,
    });
    const s1 = trackService(new GatewayProjectionService(db, {
      ready: Promise.resolve(),
      subscribeProjections: (handlers) => {
        onFrame1 = handlers.onFrame;
        return () => undefined;
      },
      ackProjection: async (ack) => {
        acks1.push(ack.throughSeq);
      },
      close: vi.fn(),
    }, undefined, {
      afterReceipt: (event) => p1.accept(event),
      retryInitialDelayMs: 2,
      retryMaxDelayMs: 5,
    }));

    try {
      await s1.start();
      onFrame1?.(frame1);
      await waitFor(() => s1.status().consecutiveFailures >= 2);
      expect(acks1).toEqual([]);
      expect(s1.diagnostics().pendingAfterCommit).toBe(1);
      expect((await db.execute("SELECT state FROM gateway_after_commit_obligations")).rows)
        .toMatchObject([{ state: "pending" }]);
    } finally {
      await s1.close();
      await p1.close();
    }

    // Replacement #1 while fault is STILL active: MUST immediately report degraded and pendingAfterCommit=1
    // with zero incoming frames, then recover autonomously without external daemon replay once unblocked!
    let onFrame2: ((frame: ProjectionFrame) => void) | undefined;
    const acks2: number[] = [];
    const p2 = new AfterReceiptProcessor(makeProxy(), {
      execute,
      mergeDaemon: async () => undefined,
      retryInitialDelayMs: 60_000,
      retryMaxDelayMs: 60_000,
    });
    const s2 = trackService(new GatewayProjectionService(db, {
      ready: Promise.resolve(),
      subscribeProjections: (handlers) => {
        onFrame2 = handlers.onFrame;
        return () => undefined;
      },
      ackProjection: async (ack) => {
        acks2.push(ack.throughSeq);
      },
      close: vi.fn(),
    }, undefined, {
      afterReceipt: (event) => p2.accept(event),
      retryInitialDelayMs: 2,
      retryMaxDelayMs: 5,
    }));

    try {
      await s2.start();
      expect(s2.status().status).toBe("degraded");
      expect(s2.status().lastError).toBe("sqlite_busy");
      expect(s2.diagnostics().pendingAfterCommit).toBe(1);
      expect(execute).toHaveBeenCalledTimes(0);

      // Unblock storage without sending any replay frame: autonomous backoff drain admits & executes once!
      blockEvalInsert = false;
      await waitFor(() => s2.status().status === "ok" && execute.mock.calls.length === 1);
      expect(s2.diagnostics().pendingAfterCommit).toBe(0);
      expect((await db.execute("SELECT * FROM gateway_after_commit_obligations")).rows).toHaveLength(0);
      expect((await db.execute("SELECT * FROM gateway_hook_pipeline_evaluations")).rows).toHaveLength(1);
      expect((await db.execute("SELECT state FROM gateway_hook_receipt_completion")).rows).toMatchObject([
        { state: "completed" },
      ]);

      // Subsequent retryPending() AND explicit duplicate replay MUST NOT re-execute hooks (exact-once!).
      await p2.retryPending();
      onFrame2?.(frame1);
      await waitFor(() => acks2.length === 1);
      expect(execute).toHaveBeenCalledTimes(1);
      expect(acks2).toEqual([1]);
      expect(s2.status().status).toBe("ok");
    } finally {
      await s2.close();
      await p2.close();
    }
  });

  it("non-transient SQLITE_CONSTRAINT retains durable obligation, stays degraded across replacement, and recovers exactly once when unblocked", async () => {
    const { AfterReceiptProcessor } = await import("../hooks/afterReceipt");
    const db = await testDb();
    let blockConstraint = true;
    const makeProxy = () => new Proxy(db, {
      get(target, prop, receiver) {
        if (prop === "execute") {
          return async (...args: Parameters<Client["execute"]>) => {
            const first = args[0] as string | { sql?: string } | undefined;
            const sql = typeof first === "string" ? first : (first?.sql ?? "");
            if (blockConstraint && sql.includes("INSERT INTO gateway_hook_pipeline_evaluations")) {
              throw Object.assign(new Error("private admission constraint SECRET_999"), {
                code: "SQLITE_CONSTRAINT",
              });
            }
            return target.execute(...args);
          };
        }
        const value = Reflect.get(target, prop, receiver);
        return typeof value === "function" ? value.bind(target) : value;
      },
    });

    const execute = vi.fn(async (req: { invocationId: string }) => ({
      invocationId: req.invocationId,
      metadata: { recoveredConstraint: true },
      executedBy: [],
    }));
    const frame1 = messageFrame(1, {
      payload: {
        messageId: "m_1",
        scope: "dm",
        fromName: "sender",
        toName: "recipient",
        body: "constraint test",
        provenance: { toName: "recipient" },
        createdAt: 1,
      },
    });

    let onFrame1: ((frame: ProjectionFrame) => void) | undefined;
    const acks1: number[] = [];
    const p1 = new AfterReceiptProcessor(makeProxy(), {
      execute,
      mergeDaemon: async () => undefined,
      retryInitialDelayMs: 60_000,
      retryMaxDelayMs: 60_000,
    });
    const s1 = trackService(new GatewayProjectionService(db, {
      ready: Promise.resolve(),
      subscribeProjections: (handlers) => {
        onFrame1 = handlers.onFrame;
        return () => undefined;
      },
      ackProjection: async (ack) => {
        acks1.push(ack.throughSeq);
      },
      close: vi.fn(),
    }, undefined, {
      afterReceipt: (event) => p1.accept(event),
      retryInitialDelayMs: 2,
      retryMaxDelayMs: 5,
    }));

    try {
      await s1.start();
      onFrame1?.(frame1);
      await waitFor(() => s1.diagnostics().skippedAfterCommit === 1);
      expect(s1.status().status).toBe("degraded");
      expect(acks1).toEqual([1]);
      expect(execute).toHaveBeenCalledTimes(0);

      // Durable failed obligation MUST exist in SQLite with no secret leakage.
      const obligationRows = (await db.execute(
        "SELECT event_id, state, attempts, last_error FROM gateway_after_commit_obligations",
      )).rows;
      expect(obligationRows).toMatchObject([
        {
          event_id: "message:m_1",
          state: "failed",
          attempts: 1,
          last_error: "projection_error",
        },
      ]);
      expect(JSON.stringify(obligationRows)).not.toContain("SECRET_999");
    } finally {
      await s1.close();
      await p1.close();
    }

    // Replacement while constraint fault is STILL active MUST stay visibly degraded!
    const p2 = new AfterReceiptProcessor(makeProxy(), {
      execute,
      mergeDaemon: async () => undefined,
      retryInitialDelayMs: 60_000,
      retryMaxDelayMs: 60_000,
    });
    const s2 = trackService(new GatewayProjectionService(db, {
      ready: Promise.resolve(),
      subscribeProjections: () => () => undefined,
      ackProjection: async () => undefined,
      close: vi.fn(),
    }, undefined, {
      afterReceipt: (event) => p2.accept(event),
      retryInitialDelayMs: 2,
      retryMaxDelayMs: 5,
    }));
    try {
      await s2.start();
      expect(s2.status().status).toBe("degraded");
      expect(execute).toHaveBeenCalledTimes(0);
    } finally {
      await s2.close();
      await p2.close();
    }

    // Once constraint fault clears, replacement recovers cleanly on start() (and replay/retryPending stays exact-once!).
    blockConstraint = false;
    let onFrame3: ((frame: ProjectionFrame) => void) | undefined;
    const acks3: number[] = [];
    const p3 = new AfterReceiptProcessor(makeProxy(), {
      execute,
      mergeDaemon: async () => undefined,
      retryInitialDelayMs: 60_000,
      retryMaxDelayMs: 60_000,
    });
    const s3 = trackService(new GatewayProjectionService(db, {
      ready: Promise.resolve(),
      subscribeProjections: (handlers) => {
        onFrame3 = handlers.onFrame;
        return () => undefined;
      },
      ackProjection: async (ack) => {
        acks3.push(ack.throughSeq);
      },
      close: vi.fn(),
    }, undefined, {
      afterReceipt: (event) => p3.accept(event),
      retryInitialDelayMs: 2,
      retryMaxDelayMs: 5,
    }));
    try {
      await s3.start();
      expect(s3.status().status).toBe("ok");
      expect(execute).toHaveBeenCalledTimes(1);
      expect((await db.execute("SELECT * FROM gateway_after_commit_obligations")).rows).toHaveLength(0);
      expect((await db.execute("SELECT * FROM gateway_hook_pipeline_evaluations")).rows).toHaveLength(1);
      expect((await db.execute("SELECT state FROM gateway_hook_receipt_completion")).rows).toMatchObject([
        { state: "completed" },
      ]);

      await p3.retryPending();
      onFrame3?.(frame1);
      await waitFor(() => acks3.length === 1);
      expect(execute).toHaveBeenCalledTimes(1);
      expect(s3.status().status).toBe("ok");
    } finally {
      await s3.close();
      await p3.close();
    }
  });

  it("publishes runtime-snapshots and agent-runtimes changeBus wakes for runtime.subagents.changed", async () => {
    const db = await testDb();
    let onFrame: ((frame: ProjectionFrame) => void) | undefined;
    const acked: number[] = [];
    const wakes: string[] = [];
    const service = trackService(new GatewayProjectionService(db, {
      ready: Promise.resolve(),
      subscribeProjections: (handlers) => {
        onFrame = handlers.onFrame;
        return () => undefined;
      },
      ackProjection: async (ack) => {
        acked.push(ack.throughSeq);
      },
      close: vi.fn(),
    }, {
      publish: (key: string) => {
        wakes.push(key);
      },
    } as never));
    await service.start();
    onFrame?.({
      t: "projection",
      event: {
        eventId: "subagents:wake-1",
        daemonEpoch: "boot-1",
        seq: 1,
        occurredAt: 100,
        kind: "runtime.subagents.changed",
        version: 1,
        payload: { runtimeId: "r_alpha", agentId: "a_alpha" },
      },
    });
    await waitFor(() => acked.includes(1));
    expect(wakes).toContain("runtime-snapshots");
    expect(wakes).toContain("runtimes");
    expect(wakes).toContain("runtime:r_alpha");
    expect(wakes).toContain("agent-runtimes:a_alpha");
    await service.close();
  });

  it("publishes fleet-roster changeBus wakes for identity.upserted, runtime.upserted, presence.changed, and runtime.stopped", async () => {
    const db = await testDb();
    let onFrame: ((frame: ProjectionFrame) => void) | undefined;
    const acked: number[] = [];
    const wakes: string[] = [];
    const service = trackService(new GatewayProjectionService(db, {
      ready: Promise.resolve(),
      subscribeProjections: (handlers) => {
        onFrame = handlers.onFrame;
        return () => undefined;
      },
      ackProjection: async (ack) => {
        acked.push(ack.throughSeq);
      },
      close: vi.fn(),
    }, {
      publish: (key: string) => {
        wakes.push(key);
      },
    } as never));
    await service.start();

    const cases: Array<{ seq: number; kind: "identity.upserted" | "runtime.upserted" | "presence.changed" | "runtime.stopped"; payload: Record<string, unknown> }> = [
      { seq: 1, kind: "identity.upserted", payload: { agentId: "a_fleet", name: "fleet-alpha" } },
      { seq: 2, kind: "runtime.upserted", payload: { runtimeId: "r_fleet", sessionId: "r_fleet", agentId: "a_fleet", harness: "claude", presence: "online", active: true } },
      { seq: 3, kind: "presence.changed", payload: { runtimeId: "r_fleet", agentId: "a_fleet", presence: "busy" } },
      { seq: 4, kind: "runtime.stopped", payload: { runtimeId: "r_fleet", agentId: "a_fleet" } },
    ];
    for (const item of cases) {
      wakes.length = 0;
      onFrame?.({
        t: "projection",
        event: {
          eventId: `fleet-${item.seq}`,
          daemonEpoch: "boot-1",
          seq: item.seq,
          occurredAt: 100 + item.seq,
          kind: item.kind,
          version: 1,
          payload: item.payload,
        },
      });
      await waitFor(() => acked.includes(item.seq));
      expect(wakes).toContain("runtime-snapshots");
      expect(wakes).toContain("fleet-roster");
    }
    await service.close();
  });

  it("emits runtime-snapshots only for runtime/identity kinds or cross-epoch transitions, never same-epoch chat/thread/topic events", async () => {
    const db = await testDb();
    let onFrame: ((frame: ProjectionFrame) => void) | undefined;
    const acked: Array<{ daemonEpoch: string; throughSeq: number }> = [];
    const wakes: string[] = [];
    const service = trackService(new GatewayProjectionService(db, {
      ready: Promise.resolve(),
      subscribeProjections: (handlers) => {
        onFrame = handlers.onFrame;
        return () => undefined;
      },
      ackProjection: async (ack) => {
        acked.push(ack);
      },
      close: vi.fn(),
    }, {
      publish: (key: string) => {
        wakes.push(key);
      },
    } as never));
    await service.start();

    // Seed initial epoch with a thread.declared + same-epoch message.accepted + topic.declared.
    onFrame?.({
      t: "projection",
      event: {
        eventId: "th-1",
        daemonEpoch: "boot-1",
        seq: 1,
        occurredAt: 100,
        kind: "thread.declared",
        version: 1,
        payload: { threadId: "t_1", name: "general" },
      },
    });
    onFrame?.({
      t: "projection",
      event: {
        eventId: "msg-1",
        daemonEpoch: "boot-1",
        seq: 2,
        occurredAt: 110,
        kind: "message.accepted",
        version: 1,
        payload: {
          messageId: "m_1",
          scope: "thread",
          threadId: "t_1",
          threadName: "general",
          fromName: "alpha",
          body: "hello",
        },
      },
    });
    onFrame?.({
      t: "projection",
      event: {
        eventId: "top-1",
        daemonEpoch: "boot-1",
        seq: 3,
        occurredAt: 120,
        kind: "topic.declared",
        version: 1,
        payload: { topic: "builds" },
      },
    });
    await waitFor(() => acked.length === 3);
    expect(wakes).toContain("thread:t_1");
    expect(wakes).toContain("thread-name:general");
    expect(wakes).not.toContain("runtime-snapshots");

    // Same-epoch runtime/identity events MUST emit runtime-snapshots.
    wakes.length = 0;
    onFrame?.({
      t: "projection",
      event: {
        eventId: "id-1",
        daemonEpoch: "boot-1",
        seq: 4,
        occurredAt: 130,
        kind: "identity.upserted",
        version: 1,
        payload: { agentId: "a_alpha", name: "alpha" },
      },
    });
    await waitFor(() => acked.length === 4);
    expect(wakes).toContain("runtime-snapshots");

    // Cross-epoch message.accepted (boot-1 -> boot-2) MUST emit runtime-snapshots.
    wakes.length = 0;
    onFrame?.({
      t: "projection",
      event: {
        eventId: "msg-cross-epoch",
        daemonEpoch: "boot-2",
        seq: 1,
        occurredAt: 200,
        kind: "message.accepted",
        version: 1,
        payload: {
          messageId: "m_cross",
          scope: "dm",
          fromName: "alpha",
          toName: "ben",
          body: "after restart",
        },
      },
    });
    await waitFor(() => acked.length === 5);
    expect(wakes).toContain("runtime-snapshots");
    expect(wakes).toContain("dm-name:alpha");

    await service.close();
  });

  it("records sanitized lastPruneError without degrading live projection status and cancels event-scheduled retention timers on close()", async () => {
    const db = await testDb();
    vi.useFakeTimers();
    let onFrame: ((frame: ProjectionFrame) => void) | undefined;
    const service = trackService(new GatewayProjectionService(db, {
      ready: Promise.resolve(),
      subscribeProjections: (handlers) => {
        onFrame = handlers.onFrame;
        return () => undefined;
      },
      ackProjection: vi.fn(async () => undefined),
      close: vi.fn(),
    }, undefined, {
      enableRetention: true,
      startupPruneDelayMs: 5_000,
      retention: {
        pruneIntervalMs: 300_000,
      },
    }));

    await service.start();
    // Idle service schedules no retention timers until a durable event is applied.
    expect(vi.getTimerCount()).toBe(0);
    onFrame?.(messageFrame(1));
    await vi.waitFor(() => expect(vi.getTimerCount()).toBe(1));
    await service.close();
    expect(vi.getTimerCount()).toBe(0);

    // Faulty DB write during explicit retention pass records sanitized error class only.
    const brokenService = trackService(new GatewayProjectionService({
      ...db,
      execute: async () => {
        throw Object.assign(
          new Error("SQLITE_FULL at /secret/path/gateway.db running DELETE FROM gateway_durable_events"),
          { code: "SQLITE_FULL" },
        );
      },
    } as unknown as Client, {
      ready: Promise.resolve(),
      subscribeProjections: () => () => undefined,
      ackProjection: vi.fn(async () => undefined),
      close: vi.fn(),
    }));
    await brokenService.runRetentionPass();
    expect(brokenService.status().status).toBe("ok");
    expect(brokenService.storageStatus().retention.lastPruneError).toBe("sqlite_full");
    const serialized = JSON.stringify(brokenService.storageStatus());
    expect(serialized).not.toContain("/secret/path");
    expect(serialized).not.toContain("DELETE FROM");
    await brokenService.close();
  });

  it("emits runtime-snapshots on cross-epoch replays without re-running afterReceipt on same-epoch duplicates", async () => {
    const db = await testDb();
    let onFrame: ((frame: ProjectionFrame) => void) | undefined;
    const acked: Array<{ daemonEpoch: string; throughSeq: number }> = [];
    const receipts: string[] = [];
    const wakes: string[] = [];

    const service = trackService(new GatewayProjectionService(db, {
      ready: Promise.resolve(),
      subscribeProjections: (handlers) => {
        onFrame = handlers.onFrame;
        return () => undefined;
      },
      ackProjection: async (ack) => {
        acked.push(ack);
      },
      close: vi.fn(),
    }, {
      publish: (key: string) => {
        wakes.push(key);
      },
    } as never, {
      afterReceipt: async (event) => {
        receipts.push(`${event.daemonEpoch}:${event.eventId}`);
      },
      retryInitialDelayMs: 5,
      retryMaxDelayMs: 20,
    }));
    await service.start();

    // Seed boot-1 runtime + message m_1 + message m_2.
    onFrame?.({
      t: "projection",
      event: {
        eventId: "rt:boot1",
        daemonEpoch: "boot-1",
        seq: 1,
        occurredAt: 10,
        kind: "runtime.upserted",
        version: 1,
        payload: { runtimeId: "r_boot1", agentId: "a_boot1", presence: "online", active: true },
      },
    });
    onFrame?.(messageFrame(2, {
      eventId: "message:m_1",
      daemonEpoch: "boot-1",
      occurredAt: 20,
      payload: { messageId: "m_1", scope: "dm", fromName: "alpha", toName: "ben", body: "one" },
    }));
    onFrame?.(messageFrame(3, {
      eventId: "message:m_2",
      daemonEpoch: "boot-1",
      occurredAt: 300,
      payload: { messageId: "m_2", scope: "dm", fromName: "alpha", toName: "ben", body: "two" },
    }));
    await waitFor(() => acked.length === 3);

    // Same-epoch duplicate of m_2: ZERO runtime-snapshots, ZERO afterReceipt, ZERO scoped chat wakes.
    wakes.length = 0;
    receipts.length = 0;
    onFrame?.(messageFrame(3, {
      eventId: "message:m_2",
      daemonEpoch: "boot-1",
      occurredAt: 300,
      payload: { messageId: "m_2", scope: "dm", fromName: "alpha", toName: "ben", body: "two" },
    }));
    await waitFor(() => acked.length === 4);
    expect(wakes).toEqual([]);
    expect(receipts).toEqual([]);

    // Cross-epoch replay transitioning boot-1 -> boot-2 emits runtime-snapshots.
    wakes.length = 0;
    onFrame?.(messageFrame(1, {
      eventId: "message:m_2",
      daemonEpoch: "boot-2",
      occurredAt: 400,
      payload: { messageId: "m_2", scope: "dm", fromName: "alpha", toName: "ben", body: "two" },
    }));
    await waitFor(() => acked.length === 5);
    expect(wakes).toContain("runtime-snapshots");

    // Retired boot-1 frame (seq=99) while cursor is on boot-2: ignored with zero wakes, zero gaps, zero regression.
    wakes.length = 0;
    receipts.length = 0;
    onFrame?.(messageFrame(99, {
      eventId: "message:m_stale_boot1",
      daemonEpoch: "boot-1",
      occurredAt: 50,
    }));
    // Follow with a valid boot-2 seq=2 topic.declared to deterministically fence queue drain without timers.
    onFrame?.({
      t: "projection",
      event: {
        eventId: "top:boot2-2",
        daemonEpoch: "boot-2",
        seq: 2,
        occurredAt: 410,
        kind: "topic.declared",
        version: 1,
        payload: { topic: "fence" },
      },
    });
    await waitFor(() => acked.length === 6);
    expect(wakes).toEqual([]);
    expect(receipts).toEqual([]);
    expect(acked.at(-1)).toEqual({ daemonEpoch: "boot-2", throughSeq: 2 });
    expect(service.status().daemonEpoch).toBe("boot-2");
    expect(getInMemoryProjectionGaps(db)).toHaveLength(0);

    // Ambiguous commit on cross-epoch replay transitioning boot-2 -> boot-3:
    // db.batch() commits then throws SQLITE_IOERR; retry MUST still publish runtime-snapshots.
    let throwAfterCommitOnce = true;
    const origBatch = db.batch.bind(db);
    vi.spyOn(db, "batch").mockImplementation((async (stmts, mode) => {
      const res = await origBatch(stmts, mode);
      if (mode === "write" && throwAfterCommitOnce) {
        throwAfterCommitOnce = false;
        throw Object.assign(new Error("SQLITE_IOERR"), { code: "SQLITE_IOERR" });
      }
      return res;
    }) as typeof db.batch);

    wakes.length = 0;
    onFrame?.(messageFrame(1, {
      eventId: "message:m_1",
      daemonEpoch: "boot-3",
      occurredAt: 500,
      payload: { messageId: "m_1", scope: "dm", fromName: "alpha", toName: "ben", body: "one" },
    }));
    await waitFor(() => acked.length === 7 && service.status().status === "ok");
    expect(wakes).toContain("runtime-snapshots");
    expect(service.status().daemonEpoch).toBe("boot-3");
    await service.close();
  });

  it("propagates newer same-state delivery.settled retries (same-epoch and cross-epoch) through GatewayProjectionService without over-deduping", async () => {
    const db = await testDb();
    let onFrame: ((frame: ProjectionFrame) => void) | undefined;
    const acked: Array<{ daemonEpoch: string; throughSeq: number }> = [];
    const wakes: string[] = [];

    const service = trackService(new GatewayProjectionService(db, {
      ready: Promise.resolve(),
      subscribeProjections: (handlers) => {
        onFrame = handlers.onFrame;
        return () => undefined;
      },
      ackProjection: async (ack) => {
        acked.push(ack);
      },
      close: vi.fn(),
    }, {
      publish: (key: string) => {
        wakes.push(key);
      },
    } as never));
    await service.start();

    const delivery = (
      daemonEpoch: string,
      seq: number,
      attempt: number,
      failedAt: number,
      errorCode: string,
      errorReason: string,
    ): ProjectionFrame => ({
      t: "projection",
      event: {
        eventId: `delivery:if1:${attempt}:failed`,
        daemonEpoch,
        seq,
        occurredAt: failedAt,
        kind: "delivery.settled",
        version: 1,
        payload: {
          inFlightId: "if1",
          messageId: "m_svc_retry",
          recipientAgentId: "a_dest",
          state: "failed",
          attempt,
          failedAt,
          errorCode,
          errorReason,
        },
      },
    });

    onFrame?.({
      t: "projection",
      event: {
        eventId: "rt:boot1",
        daemonEpoch: "boot-1",
        seq: 1,
        occurredAt: 10,
        kind: "runtime.upserted",
        version: 1,
        payload: { runtimeId: "r_boot1", agentId: "a_boot1", presence: "online", active: true },
      },
    });
    onFrame?.(delivery("boot-1", 2, 1, 100, "E1", "first"));
    onFrame?.(delivery("boot-1", 3, 2, 200, "E2", "second"));
    onFrame?.(delivery("boot-1", 4, 3, 200, "E3", "third"));
    await waitFor(() => acked.length === 4);
    expect(service.status().throughSeq).toBe(4);

    // Cross-epoch newer same-state retry in boot-2: MUST advance cursor and emit runtime-snapshots.
    wakes.length = 0;
    onFrame?.(delivery("boot-2", 1, 4, 300, "E4", "fourth"));
    await waitFor(() => acked.length === 5);
    expect(wakes).toContain("runtime-snapshots");
    expect(service.status().daemonEpoch).toBe("boot-2");
    expect(service.status().throughSeq).toBe(1);

    await service.close();
  });

  it("rejects out-of-range Node timer intervals in GatewayProjectionService options", async () => {
    const db = await testDb();
    expect(
      () =>
        new GatewayProjectionService(db, {
          ready: Promise.resolve(),
          subscribeProjections: () => () => undefined,
          ackProjection: vi.fn(async () => undefined),
          close: vi.fn(),
        }, undefined, {
          startupPruneDelayMs: MAX_NODE_TIMER_DELAY_MS + 1,
        }),
    ).toThrow(GatewayStoreConfigError);
    expect(
      () =>
        new GatewayProjectionService(db, {
          ready: Promise.resolve(),
          subscribeProjections: () => () => undefined,
          ackProjection: vi.fn(async () => undefined),
          close: vi.fn(),
        }, undefined, {
          retention: { pruneIntervalMs: MAX_NODE_TIMER_DELAY_MS + 1 },
        }),
    ).toThrow(GatewayStoreConfigError);
  });

  it("settles live and pre-existing failed scope=notification obligations without degrading projection or hooks", async () => {
    const dbPath = join(tmpdir(), `nexus-gateway-notif-${randomUUID()}.db`);
    paths.push(dbPath);
    const db = await createGatewayStore({ url: `file:${dbPath}` }, (config) => new ThreadClient(config));
    await applyGatewayDurableTestSchema(db);
    const execute = vi.fn();
    const mergeDaemon = vi.fn();
    const processor = new AfterReceiptProcessor(db, {
      execute,
      mergeDaemon,
      now: () => 1_700_000_000_000,
    });
    let onFrame: ((frame: ProjectionFrame) => void) | undefined;
    const acked: number[] = [];
    const service = trackService(new GatewayProjectionService(db, {
      ready: Promise.resolve(),
      subscribeProjections: (handlers) => {
        onFrame = handlers.onFrame;
        return () => undefined;
      },
      ackProjection: async (ack) => {
        acked.push(ack.throughSeq);
      },
      close: vi.fn(),
    }, undefined, {
      afterReceipt: (event) => processor.accept(event),
      now: () => 1_700_000_000_000,
    }));

    try {
      await applyCanonicalProjection(
        db,
        {
          eventId: "message:m_notif_failed",
          daemonEpoch: "boot-1",
          seq: 1,
          occurredAt: 100,
          kind: "message.accepted",
          version: 1,
          payload: {
            messageId: "m_notif_failed",
            scope: "notification",
            fromName: "github",
            body: "build green",
            createdAt: 100,
          },
        },
        { recordAfterCommitObligation: true },
      );
      await db.execute(
        `UPDATE gateway_after_commit_obligations
         SET state = 'failed', attempts = 31, last_error = 'projection_error'
         WHERE event_id = 'message:m_notif_failed'`,
      );

      await service.start();
      await processor.retryPending();

      expect(service.status().status).toBe("ok");
      expect(service.status().lastError).toBeNull();
      expect(processor.status()).toMatchObject({
        status: "ok",
        lastError: null,
        pendingCount: 0,
      });
      expect((await db.execute("SELECT * FROM gateway_after_commit_obligations")).rows).toHaveLength(0);
      expect((await db.execute("SELECT * FROM gateway_hook_receipt_completion")).rows).toHaveLength(0);

      onFrame?.({
        t: "projection",
        event: {
          eventId: "message:m_notif_live",
          daemonEpoch: "boot-1",
          seq: 2,
          occurredAt: 200,
          kind: "message.accepted",
          version: 1,
          payload: {
            messageId: "m_notif_live",
            scope: "notification",
            fromName: "github",
            body: "deploy done",
            createdAt: 200,
          },
        },
      });
      await waitFor(() => acked.includes(2));

      expect(service.status().status).toBe("ok");
      expect(processor.status()).toMatchObject({
        status: "ok",
        lastError: null,
        pendingCount: 0,
      });
      expect((await db.execute("SELECT * FROM gateway_after_commit_obligations")).rows).toHaveLength(0);
      expect((await db.execute("SELECT * FROM gateway_hook_receipt_completion")).rows).toHaveLength(0);
      expect(execute).not.toHaveBeenCalled();
      expect(mergeDaemon).not.toHaveBeenCalled();
    } finally {
      await service.close();
      await processor.close();
      await db.closeAndJoin();
    }
  });

  it("preserves strict FIFO order across Class B and Class A numbered frames when hotCache is active (no false sequence_gap)", async () => {
    const db = await testDb();
    const hotCache = new HotCacheStore({ inMemory: true });
    let onFrame!: (frame: ProjectionFrame) => void;
    const acked: number[] = [];
    const resyncProjections = vi.fn();

    const service = trackService(new GatewayProjectionService(db, {
      ready: Promise.resolve(),
      subscribeProjections: (handlers) => {
        onFrame = handlers.onFrame;
        return () => undefined;
      },
      ackProjection: async (ack) => {
        acked.push(ack.throughSeq);
      },
      resyncProjections,
      close: vi.fn(),
    }, undefined, { hotCache }));

    try {
      await service.start();

      // Exact live sequence pattern (B, B, B, A, B): numbered Class A frame immediately
      // follows a burst of Class B frames while hotCache is enabled.
      onFrame(messageFrame(1));
      onFrame({
        t: "projection",
        event: {
          eventId: "delivery:d_2",
          daemonEpoch: "boot-1",
          seq: 2,
          occurredAt: 20,
          kind: "delivery.settled",
          version: 1,
          payload: { messageId: "m_1", recipientAgentId: "a_1", state: "delivered" },
        },
      });
      onFrame(messageFrame(3));
      onFrame({
        t: "projection",
        event: {
          eventId: "presence:p_4",
          daemonEpoch: "boot-1",
          seq: 4,
          occurredAt: 40,
          kind: "presence.changed",
          version: 1,
          payload: { runtimeId: "r_1", presence: "busy" },
        },
      });
      onFrame(messageFrame(5));

      await waitFor(
        () => acked.includes(5) || resyncProjections.mock.calls.length > 0,
        2000,
      ).catch(() => undefined);
      await new Promise((resolve) => setTimeout(resolve, 100));

      expect(getInMemoryProjectionGaps(db)).toEqual([]);
      expect(resyncProjections).toHaveBeenCalledTimes(0);
      expect(
        (await db.execute("SELECT daemon_epoch, last_seq FROM gateway_projection_cursors WHERE consumer_id = 'daemon'")).rows.map((r) => ({ ...r })),
      ).toEqual([
        { daemon_epoch: "boot-1", last_seq: 5 },
      ]);
      expect(acked).toEqual([1, 2, 3, 4, 5]);
      expect(service.status()).toEqual({
        status: "ok",
        lastError: null,
        since: null,
        throughSeq: 5,
        daemonEpoch: "boot-1",
        consecutiveFailures: 0,
      });
    } finally {
      await service.close();
      hotCache.close();
    }
  });

  it("default pending frame capacity absorbs a full daemon replay batch (1000 events) without overflow or resync teardown", async () => {
    const db = await testDb();
    let onFrame: ((frame: ProjectionFrame) => void) | undefined;
    const acked: number[] = [];
    const resyncs: number[] = [];

    const service = trackService(new GatewayProjectionService(db, {
      ready: Promise.resolve(),
      subscribeProjections: (handlers) => {
        onFrame = handlers.onFrame;
        return () => undefined;
      },
      ackProjection: async (ack) => {
        acked.push(ack.throughSeq);
      },
      resyncProjections: () => {
        resyncs.push(acked.length);
      },
      close: vi.fn(),
    }));
    await service.start();

    // Daemon default GatewayProjectionBacklogConfig::batch_events is 1_000 (plus up to 1 gap
    // frame). Deliver a full 1_000-frame startup/replay burst synchronously as the daemon socket
    // does before awaiting ACK of the window's terminal sequence.
    const batchSize = 1_000;
    for (let seq = 1; seq <= batchSize; seq += 1) {
      onFrame?.({
        t: "projection",
        event: {
          eventId: `id_startup_${seq}`,
          daemonEpoch: "boot-1",
          seq,
          occurredAt: seq,
          kind: "identity.upserted",
          version: 1,
          payload: {
            agentId: `a_${seq}`,
            name: `agent_${seq}`,
            owner: "local-operator",
            role: "builder",
            tier: "agent",
          },
        },
      });
    }

    await waitFor(() => acked.at(-1) === batchSize || resyncs.length > 0, 5_000);
    expect(resyncs).toEqual([]);
    expect(acked.at(-1)).toBe(batchSize);
    expect(service.status().throughSeq).toBe(batchSize);
    expect(getInMemoryProjectionGaps(db)).toHaveLength(0);
    await service.close();
  });

  it("prunes expired gateway_durable_events, reclaims freelist pages via incremental_vacuum/wal_checkpoint, and serializes with concurrent live writes on ThreadClient", async () => {
    const dbPath = join(tmpdir(), `nexus-gateway-durable-ret-${randomUUID()}.db`);
    paths.push(dbPath);
    const db = await createGatewayStore({ url: `file:${dbPath}` }, (config) => new ThreadClient(config));
    await applyGatewayDurableTestSchema(db);
    const nowMs = 10_000_000;
    let onFrame: ((frame: ProjectionFrame) => void) | undefined;
    const acked: number[] = [];

    const service = trackService(new GatewayProjectionService(db, {
      ready: Promise.resolve(),
      subscribeProjections: (handlers) => {
        onFrame = handlers.onFrame;
        return () => undefined;
      },
      ackProjection: async (ack) => {
        acked.push(ack.throughSeq);
      },
      close: vi.fn(),
    }, undefined, {
      now: () => nowMs,
      enableRetention: true,
      startupPruneDelayMs: 60_000,
      vacuumMinFreelistPages: 64,
      retention: {
        pruneIntervalMs: 60_000,
        vacuumBatchPages: 256,
        vacuumMaxBatchesPerPass: 16,
      },
      durableRetention: {
        retentionDays: 1,
        retentionMs: 1_000,
        maxRows: 50,
        maxBytes: 256 * 1024 * 1024,
        pruneIntervalMs: 60_000,
        pruneBatchSize: 100,
        pruneBatchYieldMs: 1,
        pruneMaxBatchesPerPass: 10,
      },
    }));

    try {
      const payload = JSON.stringify({ data: "p".repeat(4000) });
      const payloadBytes = Buffer.byteLength(payload, "utf8");
      const tx = await db.transaction("write");
      for (let seq = 1; seq <= 300; seq += 1) {
        await tx.execute({
          sql: `INSERT INTO gateway_durable_events
                (seq, event_id, daemon_epoch, daemon_seq, topic, kind, occurred_at, payload_json, payload_bytes)
                VALUES (?, ?, 'boot-1', ?, 'sys.message.dm.alpha', 'message.accepted', ?, ?, ?)`,
          args: [seq, `dur-${seq}`, seq, 1_000 + seq, payload, payloadBytes],
        });
      }
      await tx.execute({
        sql: `INSERT INTO gateway_durable_events
              (seq, event_id, daemon_epoch, daemon_seq, topic, kind, occurred_at, payload_json, payload_bytes)
              VALUES (301, 'dur-head', 'boot-1', 301, 'sys.message.dm.alpha', 'message.accepted', ?, '{}', 2)`,
        args: [nowMs - 10],
      });
      await tx.commit();

      await service.start();
      const prunePromise = service.runRetentionPass();
      for (let seq = 1; seq <= 8; seq += 1) {
        onFrame?.(messageFrame(seq, { occurredAt: nowMs + seq }));
      }
      await waitFor(() => acked.includes(8), 5_000);
      await prunePromise;

      const storageStatus = service.storageStatus();
      expect(service.status()).toMatchObject({
        status: "ok",
        lastError: null,
        throughSeq: 8,
        consecutiveFailures: 0,
      });
      expect(storageStatus.storage.autoVacuum).toBe("incremental");
      expect(storageStatus.retention.lastPruneError).toBeNull();
      expect(storageStatus.retention.lastPrunedAt).toBe(nowMs);
      expect(storageStatus.retention.prunedRowsTotal).toBe(300);
      expect(storageStatus.retention.reclaimedPagesTotal).toBeGreaterThanOrEqual(64);
      expect((await db.execute("SELECT event_id FROM gateway_durable_events ORDER BY seq")).rows).toEqual([
        { event_id: "dur-head" },
        ...Array.from({ length: 8 }, (_, idx) => ({ event_id: `message:m_${idx + 1}` })),
      ]);
    } finally {
      await service.close();
      await db.closeAndJoin();
    }
  });
});
