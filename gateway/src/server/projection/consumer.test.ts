import { createClient, type TransactionMode } from "@libsql/client";
import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";

import { removeTempPath } from "../../test/removeTempPath";
import { migrateGatewayStore } from "../store/migrations";
import { applyGatewayDurableTestSchema } from "../store/tests/durableTestSchema";
import { countAfterCommitObligations } from "../store/repos/afterCommitObligations";
import {
  applyCanonicalProjection,
  getInMemoryProjectionGaps,
  getInMemoryProjectionQuarantine,
} from "./apply";
import {
  GatewayProjectionConsumer,
  type ProjectionFrame,
  type ProjectionTransport,
} from "./consumer";

function event(seq: number, overrides: Record<string, unknown> = {}) {
  return {
    t: "projection" as const,
    event: {
      eventId: `message:m${seq}`,
      daemonEpoch: "boot-1",
      seq,
      occurredAt: seq,
      kind: "message.accepted" as const,
      version: 1,
      payload: {
        messageId: `m${seq}`,
        scope: "dm",
        body: `body ${seq}`,
        provenance: {},
        createdAt: seq,
      },
      ...overrides,
    },
  };
}

describe("Gateway projection consumer", () => {
  const clients: ReturnType<typeof createClient>[] = [];
  const paths: string[] = [];
  async function testDb() {
    const dbPath = join(tmpdir(), `nexus-gateway-consumer-${randomUUID()}.db`);
    const db = createClient({ url: `file:${dbPath}` });
    clients.push(db);
    paths.push(dbPath);
    await migrateGatewayStore(db);
    await applyGatewayDurableTestSchema(db);
    return db;
  }
  afterEach(async () => {
    for (const client of clients.splice(0)) client.close();
    await Promise.all(paths.splice(0).map((dbPath) => removeTempPath(dbPath)));
  });

  it("ACKs only after transaction completion and ACKs duplicate replay", async () => {
    const db = await testDb();
    const order: string[] = [];
    const transport: ProjectionTransport = {
      ack: vi.fn(async () => { order.push("ack"); }),
    };
    const consumer = new GatewayProjectionConsumer(db, transport, {
      afterCommit: async () => {
        order.push("commit");
      },
    });

    const first = await consumer.handleFrame(event(1));
    const dup = await consumer.handleFrame(event(1));
    expect(first.outcome).toBe("applied");
    expect(dup.outcome).toBe("duplicate");
    expect(order).toEqual(["commit", "ack", "commit", "ack"]);
    expect(transport.ack).toHaveBeenCalledTimes(2);
    expect(
      (await db.execute("SELECT daemon_epoch, last_seq FROM gateway_projection_cursors WHERE consumer_id = 'daemon'")).rows,
    ).toMatchObject([{ daemon_epoch: "boot-1", last_seq: 1 }]);
  });

  it("does not move the durable cursor backward on stale duplicate replay", async () => {
    const db = await testDb();
    const ack = vi.fn(async () => undefined);
    const consumer = new GatewayProjectionConsumer(db, { ack });

    await consumer.handleFrame(event(1));
    await consumer.handleFrame(event(2));
    await consumer.handleFrame(event(1));

    expect(
      (await db.execute("SELECT daemon_epoch, last_seq FROM gateway_projection_cursors WHERE consumer_id = 'daemon'")).rows,
    ).toMatchObject([{ daemon_epoch: "boot-1", last_seq: 2 }]);
  });

  it("records a sequence gap and pauses ACK until bounded replay arrives", async () => {
    const db = await testDb();
    const ack = vi.fn(async () => undefined);
    const consumer = new GatewayProjectionConsumer(db, { ack });
    await consumer.handleFrame(event(2));
    expect(ack).not.toHaveBeenCalled();
    expect(getInMemoryProjectionGaps(db)).toMatchObject([
      { reason: "sequence_gap" },
    ]);
  });

  function lossGap(afterSeq: number, throughSeq: number) {
    return {
      t: "projection.gap" as const,
      gap: { daemonEpoch: "boot-1", afterSeq, throughSeq, reason: "backlog_overflow" },
    };
  }

  it("accepts a daemon-declared loss boundary and resumes after it", async () => {
    const db = await testDb();
    const ack = vi.fn(async () => undefined);
    const consumer = new GatewayProjectionConsumer(db, { ack });
    await consumer.handleFrame(event(1));
    await consumer.handleFrame(event(2));

    await consumer.handleFrame(lossGap(2, 5));
    const next = await consumer.handleFrame(event(6));

    expect(next.sequenceGap).toBeFalsy();
    expect(next.outcome).toBe("applied");
    expect(
      (await db.execute("SELECT daemon_epoch, last_seq FROM gateway_projection_cursors WHERE consumer_id = 'daemon'")).rows,
    ).toMatchObject([{ daemon_epoch: "boot-1", last_seq: 6 }]);
    expect(ack).toHaveBeenCalledWith({ daemonEpoch: "boot-1", throughSeq: 5 });
    expect(ack).toHaveBeenLastCalledWith({ daemonEpoch: "boot-1", throughSeq: 6 });
    expect(getInMemoryProjectionGaps(db)).toMatchObject([
      { reason: "backlog_overflow", afterSeq: 2, throughSeq: 5 },
    ]);
  });

  it("accepts a loss boundary on a fresh cursor (Gateway first started after the loss)", async () => {
    const db = await testDb();
    const ack = vi.fn(async () => undefined);
    const consumer = new GatewayProjectionConsumer(db, { ack });

    await consumer.handleFrame(lossGap(0, 3));
    const next = await consumer.handleFrame(event(4));

    expect(next.outcome).toBe("applied");
    expect(
      (await db.execute("SELECT daemon_epoch, last_seq FROM gateway_projection_cursors WHERE consumer_id = 'daemon'")).rows,
    ).toMatchObject([{ daemon_epoch: "boot-1", last_seq: 4 }]);
  });

  it("does not loop when the daemon resends an already accepted loss boundary", async () => {
    const db = await testDb();
    const ack = vi.fn(async () => undefined);
    const consumer = new GatewayProjectionConsumer(db, { ack });
    await consumer.handleFrame(event(1));
    await consumer.handleFrame(lossGap(1, 4));
    await consumer.handleFrame(event(5));

    const again = await consumer.handleFrame(lossGap(1, 4));
    const next = await consumer.handleFrame(event(6));

    expect(again.sequenceGap).toBeFalsy();
    expect(next.outcome).toBe("applied");
    expect(
      (await db.execute("SELECT last_seq FROM gateway_projection_cursors WHERE consumer_id = 'daemon'")).rows,
    ).toMatchObject([{ last_seq: 6 }]);
    expect(getInMemoryProjectionGaps(db)).toHaveLength(1);
  });

  it("never lets a loss boundary move the cursor backward or skip unreported events", async () => {
    const db = await testDb();
    const ack = vi.fn(async () => undefined);
    const consumer = new GatewayProjectionConsumer(db, { ack });
    await consumer.handleFrame(event(1));
    await consumer.handleFrame(event(2));
    await consumer.handleFrame(event(3));

    await consumer.handleFrame(lossGap(0, 2));
    expect(
      (await db.execute("SELECT last_seq FROM gateway_projection_cursors WHERE consumer_id = 'daemon'")).rows,
    ).toMatchObject([{ last_seq: 3 }]);

    await consumer.handleFrame(lossGap(5, 8));
    expect(
      (await db.execute("SELECT last_seq FROM gateway_projection_cursors WHERE consumer_id = 'daemon'")).rows,
    ).toMatchObject([{ last_seq: 3 }]);
  });

  it("quarantines a malformed event without poisoning the next committed event", async () => {
    const db = await testDb();
    const ack = vi.fn(async () => undefined);
    const consumer = new GatewayProjectionConsumer(db, { ack });
    await consumer.handleFrame(event(1, { payload: { messageId: "broken" } }));
    const ok2 = await consumer.handleFrame(event(2));
    expect(ok2.outcome).toBe("applied");
    expect(getInMemoryProjectionQuarantine(db)).toMatchObject([
      { eventId: "message:m1" },
    ]);
    expect(
      (await db.execute("SELECT daemon_epoch, last_seq FROM gateway_projection_cursors WHERE consumer_id = 'daemon'")).rows,
    ).toMatchObject([{ daemon_epoch: "boot-1", last_seq: 2 }]);
    expect(ack).toHaveBeenNthCalledWith(1, { daemonEpoch: "boot-1", throughSeq: 1 });
    expect(ack).toHaveBeenNthCalledWith(2, { daemonEpoch: "boot-1", throughSeq: 2 });
  });

  it("never quarantines or advances cursor on SQLITE_FULL and succeeds after recovery", async () => {
    const db = await testDb();
    const ack = vi.fn(async () => undefined);
    let remainingFailures = 1;
    const origBatch = db.batch.bind(db);
    vi.spyOn(db, "batch").mockImplementation((async (stmts, mode) => {
      if (remainingFailures > 0 && mode === "write") {
        remainingFailures -= 1;
        throw Object.assign(new Error("SQLITE_FULL: database or disk is full"), {
          code: "SQLITE_FULL",
        });
      }
      return origBatch(stmts, mode);
    }) as typeof db.batch);

    const consumer = new GatewayProjectionConsumer(db, { ack });
    await expect(consumer.handleFrame(event(1))).rejects.toThrow(/SQLITE_FULL/);
    expect(ack).not.toHaveBeenCalled();
    expect(getInMemoryProjectionQuarantine(db)).toHaveLength(0);
    expect(getInMemoryProjectionGaps(db)).toHaveLength(0);
    expect((await db.execute("SELECT * FROM gateway_projection_cursors")).rows).toHaveLength(0);

    await consumer.handleFrame(event(1));
    expect(ack).toHaveBeenCalledTimes(1);
    expect(ack).toHaveBeenCalledWith({ daemonEpoch: "boot-1", throughSeq: 1 });
    expect(getInMemoryProjectionQuarantine(db)).toHaveLength(0);
  });

  it("never quarantines or advances cursor on SQLITE_BUSY and succeeds after recovery", async () => {
    const db = await testDb();
    const ack = vi.fn(async () => undefined);
    let remainingFailures = 1;
    const origBatch = db.batch.bind(db);
    vi.spyOn(db, "batch").mockImplementation((async (stmts, mode) => {
      if (remainingFailures > 0 && mode === "write") {
        remainingFailures -= 1;
        throw Object.assign(new Error("SQLITE_BUSY: database is locked"), {
          code: "SQLITE_BUSY",
        });
      }
      return origBatch(stmts, mode);
    }) as typeof db.batch);

    const consumer = new GatewayProjectionConsumer(db, { ack });
    await expect(consumer.handleFrame(event(1))).rejects.toThrow(/SQLITE_BUSY/);
    expect(ack).not.toHaveBeenCalled();
    expect(getInMemoryProjectionQuarantine(db)).toHaveLength(0);
    expect(getInMemoryProjectionGaps(db)).toHaveLength(0);

    await consumer.handleFrame(event(1));
    expect(ack).toHaveBeenCalledTimes(1);
  });

  it("does not quarantine an already-committed event if afterCommit throws a storage error", async () => {
    const db = await testDb();
    const ack = vi.fn(async () => undefined);
    let failAfterCommit = true;
    const consumer = new GatewayProjectionConsumer(db, { ack }, {
      afterCommit: async () => {
        if (failAfterCommit) {
          throw Object.assign(new Error("SQLITE_FULL: database or disk is full"), {
            code: "SQLITE_FULL",
          });
        }
      },
    });

    await expect(consumer.handleFrame(event(1))).rejects.toThrow(/SQLITE_FULL/);
    expect(ack).not.toHaveBeenCalled();
    expect(getInMemoryProjectionQuarantine(db)).toHaveLength(0);

    failAfterCommit = false;
    await consumer.handleFrame(event(1));
    expect(ack).toHaveBeenCalledTimes(1);
    expect(getInMemoryProjectionQuarantine(db)).toHaveLength(0);
  });

  it("logs, records, and skips non-transient afterCommit errors without quarantining committed rows or blocking ACK", async () => {
    const db = await testDb();
    const ack = vi.fn(async () => undefined);
    const stderrLines: string[] = [];
    const stderrSpy = vi.spyOn(process.stderr, "write").mockImplementation(((chunk: unknown) => {
      stderrLines.push(String(chunk));
      return true;
    }) as typeof process.stderr.write);

    try {
      const consumer = new GatewayProjectionConsumer(db, { ack }, {
        afterCommit: async (ev) => {
          if (ev.seq === 1) {
            throw Object.assign(new TypeError("FK violation on secret body='PRIVATE_TEXT'"), {
              code: "SQLITE_CONSTRAINT_FOREIGNKEY",
            });
          }
        },
      });

      const outcome1 = await consumer.handleFrame(event(1));
      const outcome2 = await consumer.handleFrame(event(2));

      expect(outcome1).toMatchObject({ outcome: "applied", daemonEpoch: "boot-1", throughSeq: 1 });
      expect(outcome2).toMatchObject({ outcome: "applied", daemonEpoch: "boot-1", throughSeq: 2 });
      expect(ack).toHaveBeenCalledTimes(2);
      expect(ack).toHaveBeenNthCalledWith(1, { daemonEpoch: "boot-1", throughSeq: 1 });
      expect(ack).toHaveBeenNthCalledWith(2, { daemonEpoch: "boot-1", throughSeq: 2 });
      expect(getInMemoryProjectionQuarantine(db)).toHaveLength(0);

      expect(consumer.diagnostics().skippedAfterCommit).toBe(1);
      expect(consumer.diagnostics().lastSkipped).toMatchObject({
        stage: "afterCommit",
        eventId: "message:m1",
        seq: 1,
      });
      const joined = stderrLines.join("");
      expect(joined).toContain("op=afterCommit");
      expect(joined).toContain("errName=TypeError");
      expect(joined).toContain("rawCode=SQLITE_CONSTRAINT_FOREIGNKEY");
      expect(joined).toContain("id=message:m1");
      expect(joined).toContain("seq=1");
      expect(joined).not.toContain("PRIVATE_TEXT");
    } finally {
      stderrSpy.mockRestore();
    }
  });

  it("never ACKs or drops an unfinished transient afterCommit obligation regardless of retry count, and completes on recovery", async () => {
    const db = await testDb();
    const ack = vi.fn(async () => undefined);
    let seq1AppliedAttempts = 0;
    const seenResults: Array<"applied" | "duplicate"> = [];
    let blockSeq1 = true;
    const consumer = new GatewayProjectionConsumer(db, { ack }, {
      maxPostCommitRetries: 1,
      afterCommit: async (ev, result) => {
        if (ev.seq === 1) {
          seenResults.push(result);
          if (result !== "applied") return;
          seq1AppliedAttempts += 1;
          if (blockSeq1) {
            throw Object.assign(new Error("SQLITE_BUSY"), { code: "SQLITE_BUSY" });
          }
        }
      },
    });

    for (let attempt = 0; attempt < 5; attempt += 1) {
      await expect(consumer.handleFrame(event(1))).rejects.toThrow(/SQLITE_BUSY/);
    }
    expect(seq1AppliedAttempts).toBe(5);
    expect(ack).not.toHaveBeenCalled();
    expect(consumer.diagnostics().skippedAfterCommit).toBe(0);
    expect(consumer.diagnostics().pendingAfterCommit).toBe(1);
    expect(getInMemoryProjectionQuarantine(db)).toHaveLength(0);

    blockSeq1 = false;
    await expect(consumer.handleFrame(event(1))).resolves.toMatchObject({
      outcome: "duplicate",
      throughSeq: 1,
    });
    expect(seq1AppliedAttempts).toBe(6);
    expect(ack).toHaveBeenCalledTimes(1);
    expect(ack).toHaveBeenCalledWith({ daemonEpoch: "boot-1", throughSeq: 1 });
    expect(consumer.diagnostics().skippedAfterCommit).toBe(0);
    expect(consumer.diagnostics().pendingAfterCommit).toBe(0);

    await expect(consumer.handleFrame(event(1))).resolves.toMatchObject({
      outcome: "duplicate",
      throughSeq: 1,
    });
    expect(seq1AppliedAttempts).toBe(6);
    expect(seenResults.at(-1)).toBe("duplicate");
    expect(ack).toHaveBeenCalledTimes(2);
  });

  it("retries transient transport.ack errors up to maxAckRetries then skips and settles on exhaustion, and skips non-transient ack errors immediately", async () => {
    const db = await testDb();
    const stderrLines: string[] = [];
    const stderrSpy = vi.spyOn(process.stderr, "write").mockImplementation(((chunk: unknown) => {
      stderrLines.push(String(chunk));
      return true;
    }) as typeof process.stderr.write);

    try {
      let seq1AckAttempts = 0;
      let seq2AckAttempts = 0;
      let seq3AckAttempts = 0;
      const ack = vi.fn(async ({ throughSeq }: { daemonEpoch: string; throughSeq: number }) => {
        if (throughSeq === 1) {
          seq1AckAttempts += 1;
          if (seq1AckAttempts <= 1) {
            throw new Error("daemon projection connection is not ready");
          }
          return;
        }
        if (throughSeq === 2) {
          seq2AckAttempts += 1;
          throw Object.assign(new Error("socket closed"), { code: "EPIPE" });
        }
        if (throughSeq === 3) {
          seq3AckAttempts += 1;
          throw Object.assign(new TypeError("invalid ack arg"), { code: "ERR_INVALID_ARG_TYPE" });
        }
      });

      const consumer = new GatewayProjectionConsumer(db, { ack }, {
        maxAckRetries: 2,
      });

      await expect(consumer.handleFrame(event(1))).rejects.toThrow(/not ready/);
      await expect(consumer.handleFrame(event(1))).resolves.toMatchObject({ throughSeq: 1 });
      expect(seq1AckAttempts).toBe(2);
      expect(consumer.diagnostics().skippedAck).toBe(0);

      await expect(consumer.handleFrame(event(2))).rejects.toThrow(/socket closed/);
      await expect(consumer.handleFrame(event(2))).rejects.toThrow(/socket closed/);
      await expect(consumer.handleFrame(event(2))).resolves.toMatchObject({ throughSeq: 2 });
      expect(seq2AckAttempts).toBe(3);
      expect(consumer.diagnostics().skippedAck).toBe(1);

      await expect(consumer.handleFrame(event(3))).resolves.toMatchObject({ throughSeq: 3 });
      expect(seq3AckAttempts).toBe(1);
      expect(consumer.diagnostics().skippedAck).toBe(2);

      const joined = stderrLines.join("");
      expect(joined).toContain("op=transport.ack");
      expect(joined).toContain("rawCode=EPIPE");
      expect(joined).toContain("rawCode=ERR_INVALID_ARG_TYPE");
      expect(joined).toContain("errName=TypeError");
    } finally {
      stderrSpy.mockRestore();
    }
  });

  it("durable ownership: retains non-transient failed obligation in SQLite, survives consumer replacement, and recovers exactly once on replay", async () => {
    const db = await testDb();
    const ack1 = vi.fn(async () => undefined);
    let block = true;
    const appliedCalls: string[] = [];

    const consumer1 = new GatewayProjectionConsumer(db, { ack: ack1 }, {
      afterCommit: async (ev, result) => {
        if (result !== "applied") return;
        if (block) {
          throw Object.assign(new Error("private constraint detail SECRET_TOKEN_123"), {
            code: "SQLITE_CONSTRAINT",
          });
        }
        appliedCalls.push(ev.eventId);
      },
    });

    const outcome1 = await consumer1.handleFrame(event(1));
    expect(outcome1).toMatchObject({
      outcome: "applied",
      throughSeq: 1,
      afterCommitSkipped: true,
    });
    expect(ack1).toHaveBeenCalledTimes(1);
    expect(appliedCalls).toEqual([]);

    const rowsBefore = (await db.execute(
      "SELECT event_id, state, attempts, last_error FROM gateway_after_commit_obligations",
    )).rows;
    expect(rowsBefore).toMatchObject([
      {
        event_id: "message:m1",
        state: "failed",
        attempts: 1,
        last_error: "projection_error",
      },
    ]);
    expect(JSON.stringify(rowsBefore)).not.toContain("SECRET_TOKEN_123");

    block = false;
    const ack2 = vi.fn(async () => undefined);
    const consumer2 = new GatewayProjectionConsumer(db, { ack: ack2 }, {
      afterCommit: async (ev, result) => {
        if (result !== "applied") return;
        appliedCalls.push(ev.eventId);
      },
    });

    await consumer2.handleFrame(event(1));
    expect(appliedCalls).toEqual(["message:m1"]);
    expect((await db.execute("SELECT * FROM gateway_after_commit_obligations")).rows).toHaveLength(0);

    await consumer2.handleFrame(event(1));
    expect(appliedCalls).toEqual(["message:m1"]);
    expect(ack2).toHaveBeenCalledTimes(2);
  });

  it("syncDurableObligations reports global counts beyond 500 and drainDurableObligations paginates past 500 failing rows without starvation", async () => {
    const db = await testDb();
    await db.execute("PRAGMA journal_mode = WAL");
    await db.execute("PRAGMA synchronous = OFF");
    const stderrSpy = vi.spyOn(process.stderr, "write").mockImplementation(() => true);

    try {
      for (let seq = 1; seq <= 502; seq += 1) {
        await applyCanonicalProjection(db, event(seq).event, {
          recordAfterCommitObligation: true,
        });
      }
      await db.execute(
        "UPDATE gateway_after_commit_obligations SET state = 'failed', last_error = 'projection_error' WHERE seq <= 501",
      );

      const ack = vi.fn(async () => undefined);
      const executed: string[] = [];
      const consumer = new GatewayProjectionConsumer(db, { ack }, {
        afterCommit: async (ev) => {
          if (ev.seq <= 500) {
            throw Object.assign(new Error("persistent constraint"), {
              code: "SQLITE_CONSTRAINT",
            });
          }
          executed.push(ev.eventId);
        },
      });

      const before = await consumer.syncDurableObligations();
      expect(before).toMatchObject({
        pendingCount: 1,
        failedCount: 501,
        lastFailedErrorClass: "projection_error",
      });

      const afterPendingDrain = await consumer.drainDurableObligations({ includeFailed: false });
      expect(executed).toEqual(["message:m502"]);
      expect(afterPendingDrain).toMatchObject({
        pendingCount: 0,
        failedCount: 501,
      });

      const afterFailedDrain = await consumer.drainDurableObligations({ includeFailed: true });
      expect(executed).toEqual(["message:m502", "message:m501"]);
      expect(afterFailedDrain).toMatchObject({
        pendingCount: 0,
        failedCount: 500,
        lastFailedErrorClass: "projection_error",
      });
      expect(await countAfterCommitObligations(db, { states: ["failed"] })).toBe(500);
      expect(await countAfterCommitObligations(db, { states: ["pending"] })).toBe(0);

      const afterSecondDrain = await consumer.drainDurableObligations({ includeFailed: true });
      expect(executed).toEqual(["message:m502", "message:m501"]);
      expect(afterSecondDrain).toMatchObject({
        pendingCount: 0,
        failedCount: 500,
      });
    } finally {
      stderrSpy.mockRestore();
    }
  }, 30_000);

  it("ignores retired prior-epoch frames (including seq > 1) without gaps, cursor regression, or stale ACK", async () => {
    const db = await testDb();
    const ack = vi.fn(async () => undefined);
    const afterCommitCalls: string[] = [];
    const consumer = new GatewayProjectionConsumer(db, { ack }, {
      afterCommit: async (ev, result) => {
        afterCommitCalls.push(`${ev.daemonEpoch}:${ev.seq}:${result}`);
      },
    });

    await consumer.handleFrame(event(1, { daemonEpoch: "boot-1", occurredAt: 10 }));
    await consumer.handleFrame(event(1, { eventId: "boot2:1", daemonEpoch: "boot-2", seq: 1, occurredAt: 100 }));

    ack.mockClear();
    afterCommitCalls.length = 0;

    const outcome = await consumer.handleFrame(event(5, { eventId: "boot1:stale-5", daemonEpoch: "boot-1", seq: 5, occurredAt: 40 }));
    expect(outcome).toEqual({ outcome: "duplicate" });
    expect(ack).not.toHaveBeenCalled();
    expect(afterCommitCalls).toEqual([]);
    expect(getInMemoryProjectionGaps(db)).toHaveLength(0);
    expect(
      (await db.execute("SELECT daemon_epoch, last_seq FROM gateway_projection_cursors WHERE consumer_id = 'daemon'")).rows,
    ).toEqual([
      { daemon_epoch: "boot-2", last_seq: 1 },
    ]);
  });

  it("preserves epochChanged witness across normal retained duplicate and ambiguous duplicate commit/retry", async () => {
    const db = await testDb();
    const ack = vi.fn(async () => undefined);
    const seen: Array<{ eventId: string; result: "applied" | "duplicate"; epochChanged: boolean }> = [];
    const consumer = new GatewayProjectionConsumer(db, { ack }, {
      afterCommit: async (ev, result, context) => {
        seen.push({ eventId: ev.eventId, result, epochChanged: context.epochChanged });
      },
    });

    await consumer.handleFrame(event(1, { daemonEpoch: "boot-1", occurredAt: 10 }));
    seen.length = 0;
    await consumer.handleFrame(event(1, { daemonEpoch: "boot-2", occurredAt: 20 }));
    expect(seen).toEqual([{ eventId: "message:m1", result: "duplicate", epochChanged: true }]);

    let throwAfterBatchOnce = true;
    const origBatch = db.batch.bind(db);
    vi.spyOn(db, "batch").mockImplementation((async (stmts, mode?: TransactionMode) => {
      const res = await origBatch(stmts, mode);
      if (mode === "write" && throwAfterBatchOnce) {
        throwAfterBatchOnce = false;
        throw Object.assign(new Error("SQLITE_IOERR"), { code: "SQLITE_IOERR" });
      }
      return res;
    }) as typeof db.batch);

    seen.length = 0;
    await expect(
      consumer.handleFrame(event(1, { daemonEpoch: "boot-3", occurredAt: 30 })),
    ).rejects.toThrow(/SQLITE_IOERR/);
    expect(seen).toEqual([]);

    await consumer.handleFrame(event(1, { daemonEpoch: "boot-3", occurredAt: 30 }));
    expect(seen).toEqual([{ eventId: "message:m1", result: "duplicate", epochChanged: true }]);
  });

  it("delivers newer same-state delivery.settled retries as applied while suppressing stale or exact replays", async () => {
    const db = await testDb();
    const ack = vi.fn(async () => undefined);
    const seen: Array<{ eventId: string; result: "applied" | "duplicate"; epochChanged: boolean }> = [];
    const consumer = new GatewayProjectionConsumer(db, { ack }, {
      afterCommit: async (ev, result, context) => {
        seen.push({ eventId: ev.eventId, result, epochChanged: context.epochChanged });
      },
    });

    const deliveryFrame = (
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
          messageId: "m_delivery",
          recipientAgentId: "a_dest",
          state: "failed",
          attempt,
          failedAt,
          errorCode,
          errorReason,
        },
      },
    });

    await expect(consumer.handleFrame(deliveryFrame("boot-1", 1, 1, 100, "E1", "first"))).resolves.toMatchObject({
      outcome: "applied",
      throughSeq: 1,
    });
    await expect(consumer.handleFrame(deliveryFrame("boot-1", 2, 2, 200, "E2", "second"))).resolves.toMatchObject({
      outcome: "applied",
      throughSeq: 2,
    });
    await expect(consumer.handleFrame(deliveryFrame("boot-1", 3, 3, 200, "E3", "third"))).resolves.toMatchObject({
      outcome: "applied",
      throughSeq: 3,
    });
    expect(seen).toEqual([
      { eventId: "delivery:if1:1:failed", result: "applied", epochChanged: false },
      { eventId: "delivery:if1:2:failed", result: "applied", epochChanged: false },
      { eventId: "delivery:if1:3:failed", result: "applied", epochChanged: false },
    ]);

    seen.length = 0;
    await expect(consumer.handleFrame(deliveryFrame("boot-2", 1, 4, 300, "E4", "fourth"))).resolves.toMatchObject({
      outcome: "applied",
      daemonEpoch: "boot-2",
      throughSeq: 1,
    });
    expect(seen).toEqual([
      { eventId: "delivery:if1:4:failed", result: "applied", epochChanged: true },
    ]);

    seen.length = 0;
    await expect(consumer.handleFrame(deliveryFrame("boot-3", 1, 4, 300, "E4", "fourth"))).resolves.toMatchObject({
      outcome: "duplicate",
      daemonEpoch: "boot-3",
      throughSeq: 1,
    });
    await expect(consumer.handleFrame(deliveryFrame("boot-3", 2, 3, 300, "E3", "stale"))).resolves.toMatchObject({
      outcome: "duplicate",
      daemonEpoch: "boot-3",
      throughSeq: 2,
    });
    expect(seen).toEqual([
      { eventId: "delivery:if1:4:failed", result: "duplicate", epochChanged: true },
      { eventId: "delivery:if1:3:failed", result: "duplicate", epochChanged: false },
    ]);
  });
});
