// @vitest-environment node
import { createClient, type Client } from "@libsql/client";
import type {
  HookAfterReceiptRequest,
  HookAfterReceiptResult,
  HookExecutedBy,
} from "@shared/types";
import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { removeTempPath } from "../../test/removeTempPath";
import { DaemonIpcError } from "../daemon/ipc";
import { migrateGatewayStore } from "../store/migrations";
import { applyDurableHooksTestSchema } from "./test-fixtures/durableHooksSchema";
import { countAfterCommitObligations } from "../store/repos/afterCommitObligations";
import { applyCanonicalProjection, type CanonicalProjectionEvent } from "../projection/apply";
import { AfterReceiptProcessor } from "./afterReceipt";

const accepted: CanonicalProjectionEvent = {
  eventId: "message:m_after",
  daemonEpoch: "boot-1",
  seq: 1,
  occurredAt: 10,
  kind: "message.accepted",
  version: 1,
  payload: {
    messageId: "m_after",
    scope: "thread",
    fromName: "fixture-sender",
    fromAgentId: "a_fixture_sender",
    threadId: "t_release",
    threadName: "release",
    body: "ship it",
    mention: ["fable"],
    metadata: {
      nested: { before: true },
      _nexus: { hooks: { executedBy: [] } },
    },
    createdAt: 10,
  },
};

const execution: HookExecutedBy = {
  hookId: "index-release",
  entrypoint: "main",
  runtime: "node",
  artifactDigest: "sha256:artifact",
  invocationId: "hi_after_index",
  outcome: "success",
  attestation: { algorithm: "ed25519", signature: "signed" },
};

describe("after_receipt processing", () => {
  let db: Client;
  let dbPath: string;

  beforeEach(async () => {
    dbPath = join(tmpdir(), `nexus-after-receipt-${randomUUID()}.db`);
    db = createClient({ url: `file:${dbPath}` });
    await migrateGatewayStore(db);
    await applyDurableHooksTestSchema(db);
    await db.execute({
      sql: `INSERT OR REPLACE INTO core_shared_thread_messages_v1
            (message_id, kind, from_name, from_agent_id, thread_id, body, created_at, metadata_json, mention_json)
            VALUES (?, 'thread', ?, ?, ?, ?, ?, ?, ?)`,
      args: [
        "m_after",
        "fixture-sender",
        "a_fixture_sender",
        "t_release",
        "ship it",
        10,
        JSON.stringify({ nested: { before: true }, _nexus: { hooks: { executedBy: [] } } }),
        JSON.stringify(["fable"]),
      ],
    });
    await applyCanonicalProjection(db, accepted);
  });

  afterEach(async () => {
    db.close();
    await removeTempPath(dbPath);
  });

  it("runs one stable invocation per accepted message and retries only the daemon merge", async () => {
    const requests: HookAfterReceiptRequest[] = [];
    const execute = vi.fn(async (request: HookAfterReceiptRequest): Promise<HookAfterReceiptResult> => {
      requests.push(request);
      return {
        invocationId: request.invocationId,
        metadata: { nested: { after: true }, indexed: true },
        executedBy: [execution],
      };
    });
    const mergeDaemon = vi
      .fn()
      .mockRejectedValueOnce(new Error("daemon unavailable"))
      .mockResolvedValueOnce(undefined);
    const processor = new AfterReceiptProcessor(db, {
      execute,
      mergeDaemon,
      now: () => 20,
    });

    await expect(processor.accept(accepted)).resolves.toBe("pending");
    expect(execute).toHaveBeenCalledTimes(1);
    expect(requests[0]).toMatchObject({
      message: {
        sender: { agentId: "a_fixture_sender", name: "fixture-sender" },
        target: { verb: "post", thread: "release" },
        mention: ["fable"],
      },
      receipt: { messageId: "m_after" },
    });

    // Gateway must NOT SQL-write Core's thread messages directly; daemon `hook.metadata.merge`
    // is the sole authoritative writer of message metadata.
    const canonical = await db.execute(
      "SELECT metadata_json FROM core_shared_thread_messages_v1 WHERE message_id = 'm_after'",
    );
    expect(JSON.parse(String(canonical.rows[0]?.metadata_json))).toEqual({
      nested: { before: true },
      _nexus: { hooks: { executedBy: [] } },
    });
    expect(mergeDaemon).toHaveBeenCalledWith({
      messageId: "m_after",
      invocationId: requests[0]?.invocationId,
      metadata: {
        nested: { after: true },
        indexed: true,
        _nexus: { hooks: { executedBy: [execution] } },
      },
    });
    expect((await db.execute(
      "SELECT state, last_error FROM gateway_hook_receipt_completion WHERE message_id = 'm_after'",
    )).rows[0]).toMatchObject({ state: "merge_pending", last_error: "daemon unavailable" });

    const reconnected = new AfterReceiptProcessor(db, {
      execute,
      mergeDaemon,
      now: () => 20,
    });
    await expect(reconnected.accept(accepted)).resolves.toBe("completed");
    expect(execute).toHaveBeenCalledTimes(1);
    expect(mergeDaemon).toHaveBeenCalledTimes(2);
    expect(mergeDaemon.mock.calls[0]?.[0]).toEqual(mergeDaemon.mock.calls[1]?.[0]);
    expect((await db.execute(
      "SELECT state, merge_acked_at, metadata_patch_json FROM gateway_hook_receipt_completion WHERE message_id = 'm_after'",
    )).rows[0]).toMatchObject({ state: "completed", merge_acked_at: 20 });
    const persistedPatch = JSON.parse(String((await db.execute(
      "SELECT metadata_patch_json FROM gateway_hook_receipt_completion WHERE message_id = 'm_after'",
    )).rows[0]?.metadata_patch_json));
    expect(persistedPatch._nexus.hooks.executedBy).toHaveLength(1);
  });

  it("keeps a failed side effect visible and retries with the same invocation identity", async () => {
    const ids: string[] = [];
    const execute = vi
      .fn(async (request: HookAfterReceiptRequest): Promise<HookAfterReceiptResult> => {
        ids.push(request.invocationId);
        if (ids.length === 1) throw new Error("hook process exited 1");
        return { invocationId: request.invocationId, metadata: {}, executedBy: [] };
      });
    const processor = new AfterReceiptProcessor(db, {
      execute,
      mergeDaemon: vi.fn(async () => undefined),
      now: () => 30,
    });

    await expect(processor.accept(accepted)).resolves.toBe("pending");
    expect((await db.execute(
      "SELECT state, last_error FROM gateway_hook_receipt_completion WHERE message_id = 'm_after'",
    )).rows[0]).toMatchObject({ state: "failed", last_error: "hook process exited 1" });

    await expect(processor.retryPending()).resolves.toBe(1);
    expect(ids).toHaveLength(2);
    expect(ids[0]).toBe(ids[1]);
  });

  it("ignores delivery outcomes because receipts are message-scoped, not recipient-scoped", async () => {
    const execute = vi.fn();
    const processor = new AfterReceiptProcessor(db, {
      execute,
      mergeDaemon: vi.fn(),
    });
    await expect(processor.accept({ ...accepted, kind: "delivery.settled" })).resolves.toBe(
      "ignored",
    );
    expect(execute).not.toHaveBeenCalled();
  });

  it("retries pending receipts at runtime with capped backoff after transient SQLITE_FULL and recovers to ok without leaking raw error text", async () => {
    let remainingWriteFailures = 2;
    const origExecute = db.execute.bind(db);
    vi.spyOn(db, "execute").mockImplementation((async (...args: Parameters<Client["execute"]>) => {
      const first = args[0] as string | { sql?: string } | undefined;
      const sql = typeof first === "string" ? first : (first?.sql ?? "");
      if (
        remainingWriteFailures > 0
        && sql.includes("UPDATE gateway_hook_receipt_completion")
        && sql.includes("SET state = 'merge_pending'")
      ) {
        remainingWriteFailures -= 1;
        throw Object.assign(
          new Error(
            "SQLITE_FULL on /home/operator/.nexus/gateway.db during UPDATE bus_messages SET body = 'secret-receipt-body'",
          ),
          { code: "SQLITE_FULL" },
        );
      }
      return origExecute(...args);
    }) as typeof db.execute);

    const mergeDaemon = vi.fn(async () => undefined);
    const execute = vi.fn(async (request: HookAfterReceiptRequest): Promise<HookAfterReceiptResult> => ({
      invocationId: request.invocationId,
      metadata: { indexed: true },
      executedBy: [execution],
    }));

    const processor = new AfterReceiptProcessor(db, {
      execute,
      mergeDaemon,
      now: () => 1_700_000_000_000,
      retryInitialDelayMs: 10,
      retryMaxDelayMs: 40,
    });

    try {
      await expect(processor.accept(accepted)).resolves.toBe("pending");
      const degraded = processor.status();
      expect(degraded).toMatchObject({
        status: "degraded",
        lastError: "sqlite_full",
        since: 1_700_000_000_000,
        pendingCount: 1,
      });
      const serialized = JSON.stringify(degraded);
      expect(serialized).not.toContain("/home/operator/.nexus/gateway.db");
      expect(serialized).not.toContain("UPDATE bus_messages");
      expect(serialized).not.toContain("secret-receipt-body");

      // Automatic runtime retry recovers without restarting Gateway or calling retryPending manually.
      await expect.poll(() => processor.status().status).toBe("ok");
      expect(processor.status()).toEqual({
        status: "ok",
        lastError: null,
        since: null,
        consecutiveFailures: 0,
        pendingCount: 0,
        abandonedCount: 0,
      });
      expect(mergeDaemon).toHaveBeenCalledTimes(1);
    } finally {
      await processor.close();
    }
  });

  it("cancels runtime retry timers cleanly on close() with zero leaked timers", async () => {
    vi.useFakeTimers();
    const processor = new AfterReceiptProcessor(db, {
      execute: vi.fn(async () => {
        throw new Error("daemon offline at /tmp/secret.sock SELECT * FROM bus_messages");
      }),
      mergeDaemon: vi.fn(async () => undefined),
      now: () => 1_700_000_000_000,
      retryInitialDelayMs: 250,
      retryMaxDelayMs: 15_000,
    });
    try {
      await expect(processor.accept(accepted)).resolves.toBe("pending");
      expect(processor.status().status).toBe("degraded");
      expect(processor.status().lastError).toBe("hook_receipt_error");
      expect(vi.getTimerCount()).toBe(1);

      await processor.close();
      expect(vi.getTimerCount()).toBe(0);
    } finally {
      await processor.close();
      vi.useRealTimers();
    }
  });

  it("schedules runtime retry and marks degraded when startReceiptAttempt hits SQLITE_FULL during accept()", async () => {
    let failAttemptUpdate = true;
    const wrappedDb = new Proxy(db, {
      get(target, prop, receiver) {
        if (prop === "execute") {
          return async (...args: Parameters<Client["execute"]>) => {
            const first = args[0] as string | { sql?: string } | undefined;
            const sql = typeof first === "string" ? first : (first?.sql ?? "");
            if (failAttemptUpdate && sql.includes("attempts = attempts + 1")) {
              failAttemptUpdate = false;
              throw Object.assign(new Error("SQLITE_FULL: database or disk is full"), {
                code: "SQLITE_FULL",
              });
            }
            return target.execute(...args);
          };
        }
        const value = Reflect.get(target, prop, receiver);
        return typeof value === "function" ? value.bind(target) : value;
      },
    });
    const mergeDaemon = vi.fn(async () => undefined);
    const processor = new AfterReceiptProcessor(wrappedDb, {
      execute: vi.fn(async (request) => ({
        invocationId: request.invocationId,
        metadata: { receiptOk: true },
        executedBy: [],
      })),
      mergeDaemon,
      now: () => 1_700_000_000_000,
      retryInitialDelayMs: 10,
      retryMaxDelayMs: 40,
    });
    try {
      await expect(processor.accept(accepted)).rejects.toThrow(/SQLITE_FULL/);
      expect(processor.status()).toMatchObject({
        status: "degraded",
        lastError: "sqlite_full",
        pendingCount: 1,
      });
      await expect.poll(() => processor.status().status).toBe("ok");
      expect(mergeDaemon).toHaveBeenCalledTimes(1);
    } finally {
      await processor.close();
    }
  });

  it("keeps afterReceipt stderr diagnostics bounded (<=300 chars) and free of body/credential sentinels", async () => {
    const stderrLines: string[] = [];
    const stderrSpy = vi.spyOn(process.stderr, "write").mockImplementation(((chunk: unknown) => {
      stderrLines.push(String(chunk));
      return true;
    }) as typeof process.stderr.write);
    const bodySentinel = "HOOK_SECRET_BODY_SENTINEL_401";
    const credSentinel = "Bearer sk_live_HOOK_CRED_SENTINEL_402";
    const processor = new AfterReceiptProcessor(db, {
      execute: vi.fn(async () => {
        throw Object.assign(
          new Error(
            `SQLITE_FULL at /home/op/.nexus/gateway.db during UPDATE gateway_hook_receipt_completion SET last_error = '${bodySentinel}' ${credSentinel} ${"y".repeat(2500)}`,
          ),
          { code: "SQLITE_FULL" },
        );
      }),
      mergeDaemon: vi.fn(async () => undefined),
      now: () => 1_700_000_000_000,
      retryInitialDelayMs: 1_000,
      retryMaxDelayMs: 5_000,
    });
    try {
      await expect(processor.accept(accepted)).resolves.toBe("pending");
      expect(processor.status().lastError).toBe("sqlite_full");
      expect(stderrLines.length).toBeGreaterThanOrEqual(1);
      for (const line of stderrLines) {
        expect(line.length).toBeLessThanOrEqual(360);
        expect(line).toContain("component=hooks.receipt");
        expect(line).toContain("class=sqlite_full");
        expect(line).not.toContain(bodySentinel);
        expect(line).not.toContain("HOOK_CRED_SENTINEL_402");
      }
    } finally {
      stderrSpy.mockRestore();
      await processor.close();
    }
  });

  it("close() joins pre-claim accept() admission, prevents post-close hook execution, and rejects post-close accept()", async () => {
    let releaseInsert!: () => void;
    const insertHeld = new Promise<void>((resolve) => {
      releaseInsert = resolve;
    });
    let insertStarted!: () => void;
    const onInsertStarted = new Promise<void>((resolve) => {
      insertStarted = resolve;
    });
    const wrappedDb = new Proxy(db, {
      get(target, prop, receiver) {
        if (prop === "execute") {
          return async (...args: Parameters<Client["execute"]>) => {
            const first = args[0] as string | { sql?: string } | undefined;
            const sql = typeof first === "string" ? first : (first?.sql ?? "");
            if (sql.includes("INSERT INTO gateway_hook_pipeline_evaluations")) {
              insertStarted();
              await insertHeld;
            }
            return target.execute(...args);
          };
        }
        const value = Reflect.get(target, prop, receiver);
        return typeof value === "function" ? value.bind(target) : value;
      },
    });
    const execute = vi.fn(async (request) => ({
      invocationId: request.invocationId,
      metadata: { shouldNotRunAfterClose: true },
      executedBy: [],
    }));
    const processor = new AfterReceiptProcessor(wrappedDb, {
      execute,
      mergeDaemon: vi.fn(async () => undefined),
      now: () => 1_700_000_000_000,
      retryInitialDelayMs: 10,
      retryMaxDelayMs: 40,
    });

    const acceptPromise = processor.accept(accepted);
    await onInsertStarted;

    let closeSettled = false;
    const closePromise = processor.close().then(() => {
      closeSettled = true;
    });
    // close() MUST NOT resolve while the admitted pre-claim INSERT is still in flight.
    await new Promise((resolve) => setTimeout(resolve, 25));
    expect(closeSettled).toBe(false);

    // Release the held INSERT: close() now joins cleanly and the hook callback must NEVER start.
    releaseInsert();
    await closePromise;
    expect(closeSettled).toBe(true);
    await expect(acceptPromise).resolves.toBe("pending");
    expect(execute).not.toHaveBeenCalled();

    // Subsequent accept() calls after close() must be rejected before touching storage.
    await expect(processor.accept(accepted)).rejects.toThrow(/closed/i);
  });

  it("abandons 52 pre-existing vanished-message merge_pending rows in one pass, recovers to ok, stops retrying, and still completes fresh receipts", async () => {
    for (let i = 0; i < 52; i += 1) {
      const msgId = `m_vanished_${i}`;
      await db.execute({
        sql: `INSERT INTO gateway_hook_receipt_completion
              (message_id, invocation_id, state, claimed_at, completed_at, metadata_patch_json, executed_by_json, last_error, attempts)
              VALUES (?, ?, 'merge_pending', ?, ?, ?, '[]', ?, 1)`,
        args: [
          msgId,
          `hr_vanished_${i}`,
          1_700_000_000_000 + i,
          1_700_000_000_100 + i,
          JSON.stringify({ indexed: true }),
          `not found: message:${msgId}`,
        ],
      });
    }

    const mergeDaemon = vi.fn(async (req: { messageId: string }) => {
      if (req.messageId.startsWith("m_vanished_")) {
        throw new DaemonIpcError(`not found: message:${req.messageId}`, -32003);
      }
      return undefined;
    });
    const execute = vi.fn(async (request: HookAfterReceiptRequest): Promise<HookAfterReceiptResult> => ({
      invocationId: request.invocationId,
      metadata: { freshOk: true },
      executedBy: [execution],
    }));

    const processor = new AfterReceiptProcessor(db, {
      execute,
      mergeDaemon,
      now: () => 1_700_000_010_000,
      retryInitialDelayMs: 500,
      retryMaxDelayMs: 5_000,
    });

    try {
      await expect(processor.retryPending()).resolves.toBe(0);
      expect(mergeDaemon).toHaveBeenCalledTimes(52);
      expect(processor.status()).toEqual({
        status: "ok",
        lastError: null,
        since: null,
        consecutiveFailures: 0,
        pendingCount: 0,
        abandonedCount: 52,
      });

      // Rows remain persisted with terminal disposition and audit evidence (never deleted).
      const abandonedRows = await db.execute(
        "SELECT message_id, state, claimed_at, merge_acked_at, last_error, attempts, merge_attempts FROM gateway_hook_receipt_completion WHERE message_id LIKE 'm_vanished_%' ORDER BY claimed_at",
      );
      expect(abandonedRows.rows).toHaveLength(52);
      expect(abandonedRows.rows[0]).toMatchObject({
        message_id: "m_vanished_0",
        state: "abandoned",
        claimed_at: 1_700_000_000_000,
        merge_acked_at: null,
        last_error: "message_not_found: message:m_vanished_0",
        attempts: 1,
        merge_attempts: 1,
      });

      // Subsequent retry pass performs ZERO mergeDaemon calls.
      mergeDaemon.mockClear();
      await expect(processor.retryPending()).resolves.toBe(0);
      expect(mergeDaemon).not.toHaveBeenCalled();

      // Fresh valid receipt still completes cleanly alongside historical abandoned rows.
      await expect(processor.accept(accepted)).resolves.toBe("completed");
      expect(mergeDaemon).toHaveBeenCalledTimes(1);
      expect(processor.status()).toEqual({
        status: "ok",
        lastError: null,
        since: null,
        consecutiveFailures: 0,
        pendingCount: 0,
        abandonedCount: 52,
      });
    } finally {
      await processor.close();
    }
  }, 15_000);

  it("does NOT immediately abandon generic not-found, mismatched messageId, wrong RPC code, or SQLITE_BUSY errors", async () => {
    const cases: Array<{ label: string; error: Error }> = [
      { label: "generic-not-found", error: new Error("not found") },
      { label: "mismatched-message-id", error: new DaemonIpcError("not found: message:m_other_id", -32003) },
      { label: "method-not-found", error: new DaemonIpcError("method not found: hook.metadata.merge", -32601) },
      {
        label: "sqlite-busy-with-message",
        error: Object.assign(new Error("not found: message:m_after"), { code: "SQLITE_BUSY" }),
      },
    ];

    for (const testCase of cases) {
      await db.execute("DELETE FROM gateway_hook_receipt_completion");
      await db.execute("DELETE FROM gateway_hook_pipeline_evaluations");

      const mergeDaemon = vi.fn(async () => {
        throw testCase.error;
      });
      const processor = new AfterReceiptProcessor(db, {
        execute: vi.fn(async (request) => ({
          invocationId: request.invocationId,
          metadata: { case: testCase.label },
          executedBy: [],
        })),
        mergeDaemon,
        now: () => 1_700_000_020_000,
        retryInitialDelayMs: 60_000,
        retryMaxDelayMs: 60_000,
        maxMergeAttempts: 3,
      });

      try {
        await expect(processor.accept(accepted)).resolves.toBe("pending");
        expect(processor.status().status).toBe("degraded");
        expect(processor.status().pendingCount).toBe(1);
        expect(processor.status().abandonedCount).toBe(0);
        const row1 = (await db.execute(
          "SELECT state, attempts, merge_attempts FROM gateway_hook_receipt_completion WHERE message_id = 'm_after'",
        )).rows[0];
        expect(row1).toMatchObject({ state: "merge_pending", attempts: 1, merge_attempts: 1 });

        // Attempt 2 still retries transiently, then attempt 3 hits ceiling as merge_retry_exhausted (NOT message_not_found).
        await expect(processor.retryPending()).resolves.toBe(0);
        expect(processor.status().status).toBe("degraded");
        await expect(processor.retryPending()).resolves.toBe(0);
        const row3 = (await db.execute(
          "SELECT state, attempts, merge_attempts, last_error FROM gateway_hook_receipt_completion WHERE message_id = 'm_after'",
        )).rows[0];
        expect(row3).toMatchObject({ state: "abandoned", attempts: 1, merge_attempts: 3 });
        expect(String(row3?.last_error)).toMatch(/^merge_retry_exhausted: /);
      } finally {
        await processor.close();
      }
    }
  });

  it("bounds transient merge retries at maxMergeAttempts, records sanitized merge_retry_exhausted, and stops retrying", async () => {
    const mergeDaemon = vi.fn(async () => {
      throw new Error("daemon IPC connection failed: connect ECONNREFUSED /home/secret/.nexus/daemon.sock");
    });
    const processor = new AfterReceiptProcessor(db, {
      execute: vi.fn(async (request) => ({
        invocationId: request.invocationId,
        metadata: { indexed: true },
        executedBy: [],
      })),
      mergeDaemon,
      now: () => 1_700_000_030_000,
      retryInitialDelayMs: 60_000,
      retryMaxDelayMs: 60_000,
      maxMergeAttempts: 3,
    });

    try {
      // Attempt 1 -> stays merge_pending, degraded
      await expect(processor.accept(accepted)).resolves.toBe("pending");
      expect(processor.status()).toMatchObject({
        status: "degraded",
        pendingCount: 1,
        abandonedCount: 0,
      });

      // Attempt 2 -> stays merge_pending, degraded
      await expect(processor.retryPending()).resolves.toBe(0);
      expect(processor.status()).toMatchObject({
        status: "degraded",
        pendingCount: 1,
        abandonedCount: 0,
      });

      // Attempt 3 -> reaches ceiling, transitions to abandoned and stops retrying
      await expect(processor.retryPending()).resolves.toBe(0);
      expect(mergeDaemon).toHaveBeenCalledTimes(3);
      expect(processor.status()).toEqual({
        status: "ok",
        lastError: null,
        since: null,
        consecutiveFailures: 0,
        pendingCount: 0,
        abandonedCount: 1,
      });

      const row = (await db.execute(
        "SELECT state, last_error, attempts, merge_attempts, merge_acked_at FROM gateway_hook_receipt_completion WHERE message_id = 'm_after'",
      )).rows[0];
      expect(row).toMatchObject({
        state: "abandoned",
        attempts: 1,
        merge_attempts: 3,
        merge_acked_at: null,
      });
      expect(String(row?.last_error)).toMatch(/^merge_retry_exhausted: hook_merge_error/);
      expect(String(row?.last_error)).not.toContain("/home/secret/.nexus/daemon.sock");

      // Subsequent retry pass performs ZERO mergeDaemon calls.
      mergeDaemon.mockClear();
      await expect(processor.retryPending()).resolves.toBe(0);
      expect(mergeDaemon).not.toHaveBeenCalled();
    } finally {
      await processor.close();
    }
  });

  it("transient merge errors that recover before maxMergeAttempts settle completed cleanly", async () => {
    const mergeDaemon = vi
      .fn()
      .mockRejectedValueOnce(new Error("daemon IPC connection failed: connect ECONNREFUSED"))
      .mockRejectedValueOnce(new Error("daemon IPC request timed out after 10000ms"))
      .mockResolvedValueOnce(undefined);

    const processor = new AfterReceiptProcessor(db, {
      execute: vi.fn(async (request) => ({
        invocationId: request.invocationId,
        metadata: { recovered: true },
        executedBy: [execution],
      })),
      mergeDaemon,
      now: () => 1_700_000_040_000,
      retryInitialDelayMs: 60_000,
      retryMaxDelayMs: 60_000,
      maxMergeAttempts: 3,
    });

    try {
      await expect(processor.accept(accepted)).resolves.toBe("pending");
      expect(processor.status().status).toBe("degraded");

      await expect(processor.retryPending()).resolves.toBe(0);
      expect(processor.status().status).toBe("degraded");

      await expect(processor.retryPending()).resolves.toBe(1);
      expect(mergeDaemon).toHaveBeenCalledTimes(3);
      expect(processor.status()).toEqual({
        status: "ok",
        lastError: null,
        since: null,
        consecutiveFailures: 0,
        pendingCount: 0,
        abandonedCount: 0,
      });
      const row = (await db.execute(
        "SELECT state, attempts, merge_attempts, merge_acked_at FROM gateway_hook_receipt_completion WHERE message_id = 'm_after'",
      )).rows[0];
      expect(row).toMatchObject({
        state: "completed",
        attempts: 1,
        merge_attempts: 3,
        merge_acked_at: 1_700_000_040_000,
      });
    } finally {
      await processor.close();
    }
  });

  it("keeps hooks status degraded on genuine hook execution failures even when historical abandoned rows exist", async () => {
    await db.execute({
      sql: `INSERT INTO gateway_hook_receipt_completion
            (message_id, invocation_id, state, claimed_at, completed_at, metadata_patch_json, executed_by_json, last_error, attempts)
            VALUES ('m_old_abandoned', 'hr_old', 'abandoned', 1000, 1001, '{}', '[]', 'message_not_found: message:m_old_abandoned', 2)`,
      args: [],
    });

    const processor = new AfterReceiptProcessor(db, {
      execute: vi.fn(async () => {
        throw new Error("genuine hook handler crash");
      }),
      mergeDaemon: vi.fn(async () => undefined),
      now: () => 1_700_000_050_000,
      retryInitialDelayMs: 60_000,
      retryMaxDelayMs: 60_000,
    });

    try {
      await expect(processor.accept(accepted)).resolves.toBe("pending");
      expect(processor.status()).toMatchObject({
        status: "degraded",
        lastError: "hook_receipt_error",
        pendingCount: 1,
        abandonedCount: 1,
      });
      expect(processor.status().consecutiveFailures).toBeGreaterThanOrEqual(1);
    } finally {
      await processor.close();
    }
  });

  it("merge retry budget is independent of prior hook-execution failures (exhaustion and recovery mirror)", async () => {
    // Part A: 2 prior hook failures + hook success -> gets 3 full transient merge attempts before abandoning.
    let hookRuns = 0;
    const execute = vi.fn(async (request: HookAfterReceiptRequest): Promise<HookAfterReceiptResult> => {
      hookRuns += 1;
      if (hookRuns < 3) throw new Error("temporary hook runner failure");
      return {
        invocationId: request.invocationId,
        metadata: { hookDone: true },
        executedBy: [execution],
      };
    });
    const mergeDaemon = vi.fn(async () => {
      throw new Error("daemon temporarily unavailable");
    });

    const processor = new AfterReceiptProcessor(db, {
      execute,
      mergeDaemon,
      now: () => 1_700_000_060_000,
      retryInitialDelayMs: 60_000,
      retryMaxDelayMs: 60_000,
      maxMergeAttempts: 3,
    });

    try {
      // Hook failure #1 & #2
      await expect(processor.accept(accepted)).resolves.toBe("pending");
      await expect(processor.retryPending()).resolves.toBe(0);
      expect(mergeDaemon).not.toHaveBeenCalled();

      // Hook attempt #3 succeeds, then merge attempt #1 fails transiently -> MUST stay merge_pending!
      await expect(processor.retryPending()).resolves.toBe(0);
      expect(execute).toHaveBeenCalledTimes(3);
      expect(mergeDaemon).toHaveBeenCalledTimes(1);
      const afterMerge1 = (await db.execute(
        "SELECT * FROM gateway_hook_receipt_completion WHERE message_id = 'm_after'",
      )).rows[0];
      expect(afterMerge1?.state).toBe("merge_pending");
      expect(afterMerge1?.attempts).toBe(3);
      expect(afterMerge1?.merge_attempts).toBe(1);

      // Merge attempt #2 fails transiently -> STILL merge_pending, hook NOT re-executed.
      await expect(processor.retryPending()).resolves.toBe(0);
      expect(execute).toHaveBeenCalledTimes(3);
      expect(mergeDaemon).toHaveBeenCalledTimes(2);
      const afterMerge2 = (await db.execute(
        "SELECT * FROM gateway_hook_receipt_completion WHERE message_id = 'm_after'",
      )).rows[0];
      expect(afterMerge2?.state).toBe("merge_pending");
      expect(afterMerge2?.attempts).toBe(3);
      expect(afterMerge2?.merge_attempts).toBe(2);

      // Merge attempt #3 fails transiently -> abandons at merge_attempts = 3, attempts stays 3.
      await expect(processor.retryPending()).resolves.toBe(0);
      expect(execute).toHaveBeenCalledTimes(3);
      expect(mergeDaemon).toHaveBeenCalledTimes(3);
      const afterMerge3 = (await db.execute(
        "SELECT * FROM gateway_hook_receipt_completion WHERE message_id = 'm_after'",
      )).rows[0];
      expect(afterMerge3).toMatchObject({
        state: "abandoned",
        attempts: 3,
        merge_attempts: 3,
      });
      expect(String(afterMerge3?.last_error)).toMatch(/^merge_retry_exhausted: hook_merge_error \(attempts=3\)$/);
    } finally {
      await processor.close();
    }

    // Part B (positive mirror): 2 prior hook failures + 2 transient merge failures + 3rd merge succeeds -> completed!
    await db.execute("DELETE FROM gateway_hook_receipt_completion");
    await db.execute("DELETE FROM gateway_hook_pipeline_evaluations");
    let mirrorRuns = 0;
    const mirrorExecute = vi.fn(async (request: HookAfterReceiptRequest): Promise<HookAfterReceiptResult> => {
      mirrorRuns += 1;
      if (mirrorRuns < 3) throw new Error("temporary hook runner failure");
      return {
        invocationId: request.invocationId,
        metadata: { recovered: true },
        executedBy: [execution],
      };
    });
    const mirrorMerge = vi
      .fn()
      .mockRejectedValueOnce(new Error("daemon temporarily unavailable #1"))
      .mockRejectedValueOnce(new Error("daemon temporarily unavailable #2"))
      .mockResolvedValueOnce(undefined);

    const mirrorProcessor = new AfterReceiptProcessor(db, {
      execute: mirrorExecute,
      mergeDaemon: mirrorMerge,
      now: () => 1_700_000_061_000,
      retryInitialDelayMs: 60_000,
      retryMaxDelayMs: 60_000,
      maxMergeAttempts: 3,
    });

    try {
      await expect(mirrorProcessor.accept(accepted)).resolves.toBe("pending");
      await expect(mirrorProcessor.retryPending()).resolves.toBe(0);
      await expect(mirrorProcessor.retryPending()).resolves.toBe(0); // hook succeeds + merge #1 fails
      await expect(mirrorProcessor.retryPending()).resolves.toBe(0); // merge #2 fails
      await expect(mirrorProcessor.retryPending()).resolves.toBe(1); // merge #3 succeeds!
      expect(mirrorExecute).toHaveBeenCalledTimes(3);
      expect(mirrorMerge).toHaveBeenCalledTimes(3);
      expect(mirrorProcessor.status()).toEqual({
        status: "ok",
        lastError: null,
        since: null,
        consecutiveFailures: 0,
        pendingCount: 0,
        abandonedCount: 0,
      });
      const row = (await db.execute(
        "SELECT * FROM gateway_hook_receipt_completion WHERE message_id = 'm_after'",
      )).rows[0];
      expect(row).toMatchObject({
        state: "completed",
        attempts: 3,
        merge_attempts: 3,
        merge_acked_at: 1_700_000_061_000,
      });
    } finally {
      await mirrorProcessor.close();
    }
  });

  it("enforces maxMergeAttempts strictly under SQLITE_BUSY on failReceiptMerge and abandonReceiptMerge without extra RPCs", async () => {
    let failMergeBusy = true;
    let abandonMergeBusy = true;
    let rejectedFailWrites = 0;
    let rejectedAbandonWrites = 0;
    const proxy = new Proxy(db, {
      get(target, prop, receiver) {
        if (prop === "execute") {
          return async (...args: Parameters<Client["execute"]>) => {
            const arg = args[0] as string | { sql?: string };
            const sql = (typeof arg === "string" ? arg : arg.sql ?? "").replace(/\s+/g, " ");
            if (failMergeBusy && sql.includes("SET state = 'merge_pending', last_error = ?")) {
              rejectedFailWrites += 1;
              throw Object.assign(new Error("database is locked"), { code: "SQLITE_BUSY" });
            }
            if (abandonMergeBusy && sql.includes("SET state = 'abandoned'")) {
              rejectedAbandonWrites += 1;
              throw Object.assign(new Error("database is locked"), { code: "SQLITE_BUSY" });
            }
            return target.execute(...args);
          };
        }
        const value = Reflect.get(target, prop, receiver);
        return typeof value === "function" ? value.bind(target) : value;
      },
    });

    const mergeDaemon = vi.fn(async () => {
      throw new Error("daemon temporarily unavailable");
    });
    const processor = new AfterReceiptProcessor(proxy, {
      execute: vi.fn(async (request) => ({
        invocationId: request.invocationId,
        metadata: { busyTest: true },
        executedBy: [],
      })),
      mergeDaemon,
      now: () => 1_700_000_070_000,
      retryInitialDelayMs: 60_000,
      retryMaxDelayMs: 60_000,
      maxMergeAttempts: 3,
    });

    try {
      await processor.accept(accepted);
      // 5 retry passes while BOTH failReceiptMerge and abandonReceiptMerge throw SQLITE_BUSY.
      for (let i = 0; i < 5; i += 1) {
        await processor.retryPending();
      }
      expect(rejectedFailWrites).toBeGreaterThan(0);
      expect(rejectedAbandonWrites).toBeGreaterThan(0);
      // Strict RPC cap invariant: NEVER exceeds maxMergeAttempts === 3!
      expect(mergeDaemon).toHaveBeenCalledTimes(3);
      expect(processor.status().status).toBe("degraded");

      // Once SQLITE_BUSY clears, next retry pass finishes durable abandon with 0 extra RPCs!
      failMergeBusy = false;
      abandonMergeBusy = false;
      await expect(processor.retryPending()).resolves.toBe(0);
      expect(mergeDaemon).toHaveBeenCalledTimes(3);
      expect(processor.status()).toEqual({
        status: "ok",
        lastError: null,
        since: null,
        consecutiveFailures: 0,
        pendingCount: 0,
        abandonedCount: 1,
      });

      const row = (await db.execute(
        "SELECT * FROM gateway_hook_receipt_completion WHERE message_id = 'm_after'",
      )).rows[0];
      expect(row).toMatchObject({
        state: "abandoned",
        attempts: 1,
        merge_attempts: 3,
      });
      expect(String(row?.last_error)).toMatch(/^merge_retry_exhausted: hook_merge_error \(attempts=3\)$/);
    } finally {
      await processor.close();
    }
  });

  it("durably reserves merge_attempts before dispatch so budget survives post-response checkpoint SQLITE_BUSY and clean processor replacement", async () => {
    let blockPostResponseCheckpoints = true;
    const proxy = new Proxy(db, {
      get(target, prop, receiver) {
        if (prop === "execute") {
          return async (...args: Parameters<Client["execute"]>) => {
            const arg = args[0] as string | { sql?: string };
            const sql = (typeof arg === "string" ? arg : arg.sql ?? "").replace(/\s+/g, " ");
            if (
              blockPostResponseCheckpoints
              && (
                sql.includes("SET state = 'merge_pending', last_error = ?")
                || sql.includes("SET state = 'abandoned'")
              )
            ) {
              throw Object.assign(new Error("database is locked"), { code: "SQLITE_BUSY" });
            }
            return target.execute(...args);
          };
        }
        const value = Reflect.get(target, prop, receiver);
        return typeof value === "function" ? value.bind(target) : value;
      },
    });

    const mergeDaemon = vi.fn(async () => {
      throw new Error("daemon temporarily unavailable");
    });
    const options = {
      execute: vi.fn(async (request: HookAfterReceiptRequest) => ({
        invocationId: request.invocationId,
        metadata: { replacementCheck: true },
        executedBy: [],
      })),
      mergeDaemon,
      now: () => 1_700_000_080_000,
      retryInitialDelayMs: 60_000,
      retryMaxDelayMs: 60_000,
      maxMergeAttempts: 3,
    };

    let processor = new AfterReceiptProcessor(proxy, options);
    try {
      await processor.accept(accepted);
      await processor.retryPending();
      await processor.retryPending();
      expect(mergeDaemon).toHaveBeenCalledTimes(3);

      // Durable merge_attempts is ALREADY 3 in SQLite (with merge_acked_at = NULL — never invented success).
      const preReplaceRow = (await db.execute(
        "SELECT state, attempts, merge_attempts, merge_acked_at FROM gateway_hook_receipt_completion WHERE message_id = 'm_after'",
      )).rows[0];
      expect(preReplaceRow).toMatchObject({
        state: "merge_pending",
        attempts: 1,
        merge_attempts: 3,
        merge_acked_at: null,
      });

      // Close and cleanly replace the processor over the SAME SQLite database.
      await processor.close();
      processor = new AfterReceiptProcessor(proxy, options);
      await processor.retryPending();
      // Replacement processor MUST NOT dispatch a 4th RPC!
      expect(mergeDaemon).toHaveBeenCalledTimes(3);
      expect(processor.status().status).toBe("degraded");

      // Once checkpoint contention clears, replacement finishes durable abandon with 0 additional RPCs.
      blockPostResponseCheckpoints = false;
      await processor.retryPending();
      expect(mergeDaemon).toHaveBeenCalledTimes(3);
      expect(processor.status()).toMatchObject({
        status: "ok",
        pendingCount: 0,
        abandonedCount: 1,
      });
      const finalRow = (await db.execute(
        "SELECT state, attempts, merge_attempts, merge_acked_at, last_error FROM gateway_hook_receipt_completion WHERE message_id = 'm_after'",
      )).rows[0];
      expect(finalRow).toMatchObject({
        state: "abandoned",
        attempts: 1,
        merge_attempts: 3,
        merge_acked_at: null,
      });
    } finally {
      await processor.close();
    }
  });

  it("refuses to dispatch unaccounted merge RPCs when pre-dispatch reservation fails with SQLITE_BUSY (even across processor replacement)", async () => {
    let blockReservation = true;
    const proxy = new Proxy(db, {
      get(target, prop, receiver) {
        if (prop === "execute") {
          return async (...args: Parameters<Client["execute"]>) => {
            const arg = args[0] as string | { sql?: string };
            const sql = typeof arg === "string" ? arg : arg.sql ?? "";
            if (blockReservation && sql.includes("merge_attempts =")) {
              throw Object.assign(new Error("database is locked"), { code: "SQLITE_BUSY" });
            }
            return target.execute(...args);
          };
        }
        const value = Reflect.get(target, prop, receiver);
        return typeof value === "function" ? value.bind(target) : value;
      },
    });

    const mergeDaemon = vi.fn(async () => undefined);
    const options = {
      execute: vi.fn(async (request: HookAfterReceiptRequest) => ({
        invocationId: request.invocationId,
        metadata: { reservationTest: true },
        executedBy: [],
      })),
      mergeDaemon,
      now: () => 1_700_000_081_000,
      retryInitialDelayMs: 60_000,
      retryMaxDelayMs: 60_000,
      maxMergeAttempts: 3,
    };

    let processor = new AfterReceiptProcessor(proxy, options);
    try {
      await expect(processor.accept(accepted)).resolves.toBe("pending");
      await processor.retryPending();
      await processor.retryPending();
      // ZERO unaccounted RPCs dispatched while pre-dispatch reservation cannot persist!
      expect(mergeDaemon).toHaveBeenCalledTimes(0);
      expect(processor.status()).toMatchObject({
        status: "degraded",
        lastError: "sqlite_busy",
      });

      // Replace processor while still blocked -> STILL zero unaccounted RPCs.
      await processor.close();
      processor = new AfterReceiptProcessor(proxy, options);
      await processor.retryPending();
      expect(mergeDaemon).toHaveBeenCalledTimes(0);

      // Unblock storage -> reserves attempt 1 durably, dispatches RPC once, completes cleanly!
      blockReservation = false;
      await expect(processor.retryPending()).resolves.toBe(1);
      expect(mergeDaemon).toHaveBeenCalledTimes(1);
      const row = (await db.execute(
        "SELECT state, attempts, merge_attempts, merge_acked_at FROM gateway_hook_receipt_completion WHERE message_id = 'm_after'",
      )).rows[0];
      expect(row).toMatchObject({
        state: "completed",
        attempts: 1,
        merge_attempts: 1,
        merge_acked_at: 1_700_000_081_000,
      });
    } finally {
      await processor.close();
    }
  });

  it("preserves successful-merge/failed-ack no-resend and never evicts sole pending-ack owners at cache capacity", async () => {
    // Seed two additional accepted messages so we exceed maxMergeProgressEntries=2.
    const basePayload = accepted.payload as Record<string, unknown>;
    const msgIds = ["m_after", "m_cap_2", "m_cap_3"];
    for (let i = 1; i < msgIds.length; i += 1) {
      const id = msgIds[i]!;
      await applyCanonicalProjection(db, {
        ...accepted,
        eventId: `message:${id}`,
        seq: i + 1,
        occurredAt: 10 + i,
        payload: { ...basePayload, messageId: id, createdAt: 10 + i },
      });
    }

    let blockAck = true;
    const proxy = new Proxy(db, {
      get(target, prop, receiver) {
        if (prop === "execute") {
          return async (...args: Parameters<Client["execute"]>) => {
            const arg = args[0] as string | { sql?: string };
            const sql = (typeof arg === "string" ? arg : arg.sql ?? "").replace(/\s+/g, " ");
            if (blockAck && sql.includes("SET state = 'completed', merge_acked_at = ?")) {
              throw Object.assign(new Error("database is locked"), { code: "SQLITE_BUSY" });
            }
            return target.execute(...args);
          };
        }
        const value = Reflect.get(target, prop, receiver);
        return typeof value === "function" ? value.bind(target) : value;
      },
    });

    const mergeDaemon = vi.fn(async () => undefined);
    const processor = new AfterReceiptProcessor(proxy, {
      execute: vi.fn(async (request: HookAfterReceiptRequest) => ({
        invocationId: request.invocationId,
        metadata: { ackTest: true },
        executedBy: [],
      })),
      mergeDaemon,
      now: () => 1_700_000_082_000,
      retryInitialDelayMs: 60_000,
      retryMaxDelayMs: 60_000,
      maxMergeAttempts: 3,
      maxMergeProgressEntries: 2,
    });

    try {
      // All 3 receipts succeed on mergeDaemon (1 RPC each = 3 total), then fail acknowledgeReceiptMerge.
      // Because maxMergeProgressEntries is 2, a buggy LRU eviction would evict m_after's pendingAckedAt
      // and cause m_after to re-send mergeDaemon!
      for (let i = 0; i < msgIds.length; i += 1) {
        const id = msgIds[i]!;
        const ev: CanonicalProjectionEvent = {
          ...accepted,
          eventId: `message:${id}`,
          seq: i + 1,
          occurredAt: 10 + i,
          payload: { ...basePayload, messageId: id, createdAt: 10 + i },
        };
        await expect(processor.accept(ev)).resolves.toBe("pending");
      }
      expect(mergeDaemon).toHaveBeenCalledTimes(3);

      // Retrying while ack is still blocked must perform ZERO re-sends for ALL 3 messages!
      await expect(processor.retryPending()).resolves.toBe(0);
      expect(mergeDaemon).toHaveBeenCalledTimes(3);

      // Once ack unblocks, all 3 settle completed with ZERO extra mergeDaemon RPCs!
      blockAck = false;
      await expect(processor.retryPending()).resolves.toBe(3);
      expect(mergeDaemon).toHaveBeenCalledTimes(3);
      expect(processor.status()).toEqual({
        status: "ok",
        lastError: null,
        since: null,
        consecutiveFailures: 0,
        pendingCount: 0,
        abandonedCount: 0,
      });
    } finally {
      await processor.close();
    }
  });

  it("retryPending paginates past 500 persistently failed obligations to recover #501+ exactly once without infinite looping", async () => {
    const scaleDbPath = join(tmpdir(), `nexus-after-receipt-n1-${randomUUID()}.db`);
    const scaleDb = createClient({ url: `file:${scaleDbPath}` });
    const stderrSpy = vi.spyOn(process.stderr, "write").mockImplementation(() => true);
    try {
      await migrateGatewayStore(scaleDb);
      await applyDurableHooksTestSchema(scaleDb);
      await scaleDb.execute("PRAGMA journal_mode = WAL");
      await scaleDb.execute("PRAGMA synchronous = OFF");
      const total = 501;
      for (let seq = 1; seq <= total; seq += 1) {
        await applyCanonicalProjection(
          scaleDb,
          {
            eventId: `message:n1_${seq}`,
            daemonEpoch: "boot-n1",
            seq,
            occurredAt: seq,
            kind: "message.accepted",
            version: 1,
            payload: {
              messageId: `n1_${seq}`,
              scope: "dm",
              fromName: "sender",
              toName: "recipient",
              body: `body ${seq}`,
              createdAt: seq,
            },
          },
          { recordAfterCommitObligation: true },
        );
      }
      await scaleDb.execute(
        "UPDATE gateway_after_commit_obligations SET state = 'failed', last_error = 'projection_error'",
      );
      await scaleDb.execute(
        "CREATE TRIGGER block_first_500 BEFORE INSERT ON gateway_hook_pipeline_evaluations WHEN NEW.message_id != 'n1_501' BEGIN SELECT RAISE(ABORT, 'persistent constraint'); END",
      );

      const execute = vi.fn(async (request: HookAfterReceiptRequest) => ({
        invocationId: request.invocationId,
        metadata: { recoveredTail: true },
        executedBy: [],
      }));
      const mergeDaemon = vi.fn(async () => undefined);
      const processor = new AfterReceiptProcessor(scaleDb, {
        execute,
        mergeDaemon,
        now: () => 1_700_000_090_000,
        retryInitialDelayMs: 60_000,
        retryMaxDelayMs: 60_000,
      });

      try {
        await expect(processor.retryPending()).resolves.toBe(1);
        // Second pass must NOT re-execute #501 or loop infinitely on the 500 failing rows.
        await expect(processor.retryPending()).resolves.toBe(0);

        expect(execute).toHaveBeenCalledTimes(1);
        expect(execute.mock.calls[0]?.[0]?.receipt.messageId).toBe("n1_501");
        expect(mergeDaemon).toHaveBeenCalledTimes(1);

        const tailRow = (await scaleDb.execute({
          sql: "SELECT state FROM gateway_hook_receipt_completion WHERE message_id = ?",
          args: ["n1_501"],
        })).rows;
        expect(tailRow).toEqual([{ state: "completed" }]);
        expect(await countAfterCommitObligations(scaleDb)).toBe(500);
        expect(await countAfterCommitObligations(scaleDb, { states: ["failed"] })).toBe(500);
        expect(processor.status()).toMatchObject({
          status: "degraded",
          pendingCount: 500,
        });
      } finally {
        await processor.close();
      }
    } finally {
      stderrSpy.mockRestore();
      scaleDb.close();
      await removeTempPath(scaleDbPath);
    }
  }, 30_000);

  it("settles scope=notification message.accepted as a completed no-op while preserving failure for unknown scopes", async () => {
    const execute = vi.fn();
    const mergeDaemon = vi.fn();
    const processor = new AfterReceiptProcessor(db, {
      execute,
      mergeDaemon,
      now: () => 50,
    });

    try {
      const notifEvent: CanonicalProjectionEvent = {
        eventId: "message:m_notif_1",
        daemonEpoch: "boot-1",
        seq: 2,
        occurredAt: 20,
        kind: "message.accepted",
        version: 1,
        payload: {
          messageId: "m_notif_1",
          scope: "notification",
          fromName: "github",
          body: "CI passed",
          createdAt: 20,
        },
      };
      await applyCanonicalProjection(db, notifEvent, { recordAfterCommitObligation: true });
      await expect(processor.accept(notifEvent)).resolves.toBe("completed");
      expect(await countAfterCommitObligations(db)).toBe(0);
      expect((await db.execute("SELECT * FROM gateway_hook_receipt_completion")).rows).toHaveLength(0);
      expect(processor.status()).toMatchObject({ status: "ok", lastError: null, pendingCount: 0 });

      const failedNotifEvent: CanonicalProjectionEvent = {
        eventId: "message:m_notif_2",
        daemonEpoch: "boot-1",
        seq: 3,
        occurredAt: 30,
        kind: "message.accepted",
        version: 1,
        payload: {
          messageId: "m_notif_2",
          scope: "notification",
          fromName: "github",
          body: "release tagged",
          createdAt: 30,
        },
      };
      await applyCanonicalProjection(db, failedNotifEvent, { recordAfterCommitObligation: true });
      await db.execute(
        `UPDATE gateway_after_commit_obligations
         SET state = 'failed', attempts = 49, last_error = 'projection_error'
         WHERE event_id = 'message:m_notif_2'`,
      );
      await expect(processor.retryPending()).resolves.toBe(1);
      expect(await countAfterCommitObligations(db)).toBe(0);
      expect((await db.execute("SELECT * FROM gateway_hook_receipt_completion")).rows).toHaveLength(0);
      expect(processor.status()).toMatchObject({ status: "ok", lastError: null, pendingCount: 0 });

      expect(() =>
        processor.accept({
          ...accepted,
          eventId: "message:m_unknown_scope",
          seq: 4,
          payload: {
            messageId: "m_unknown_scope",
            scope: "bogus",
            fromName: "fixture-sender",
            body: "invalid",
          },
        }),
      ).toThrow("unsupported accepted-message scope bogus");
      expect(execute).not.toHaveBeenCalled();
      expect(mergeDaemon).not.toHaveBeenCalled();
    } finally {
      await processor.close();
    }
  });

  it("enforces per-message single-flight across concurrent dispatchers sharing a DB client", async () => {
    let releaseFinalMerge!: () => void;
    let finalMergeStarted!: () => void;
    const finalMergeReady = new Promise<void>((resolve) => {
      finalMergeStarted = resolve;
    });
    let calls = 0;
    const mergeDaemon = vi.fn(async () => {
      calls += 1;
      if (calls === 1) throw new Error("transient_attempt_1");
      finalMergeStarted();
      await new Promise<void>((resolve) => {
        releaseFinalMerge = resolve;
      });
    });

    const options = {
      execute: vi.fn(async (request: HookAfterReceiptRequest) => ({
        invocationId: request.invocationId,
        metadata: { singleFlight: true },
        executedBy: [],
      })),
      mergeDaemon,
      now: () => 1_700_000_090_000,
      retryInitialDelayMs: 60_000,
      retryMaxDelayMs: 60_000,
      maxMergeAttempts: 2,
    };

    const p1 = new AfterReceiptProcessor(db, options);
    const p2 = new AfterReceiptProcessor(db, options);
    try {
      // Attempt 1 fails transiently -> state=merge_pending, merge_attempts=1.
      await expect(p1.accept(accepted)).resolves.toBe("pending");
      expect(mergeDaemon).toHaveBeenCalledTimes(1);

      // Start attempt 2 on p1 (final attempt); hold mergeDaemon open.
      const retry1 = p1.retryPending();
      await finalMergeReady;

      // While p1's final merge RPC is in flight, p2 attempts to retry the SAME message.
      // Single-flight joins p1's in-flight promise without abandoning or sending a 3rd RPC.
      const retry2 = p2.retryPending();

      const midRow = (await db.execute(
        "SELECT state, merge_attempts, merge_acked_at FROM gateway_hook_receipt_completion WHERE message_id = 'm_after'",
      )).rows[0];
      expect(midRow).toMatchObject({
        state: "merge_pending",
        merge_attempts: 2,
        merge_acked_at: null,
      });

      releaseFinalMerge();
      await expect(retry1).resolves.toBe(1);
      await expect(retry2).resolves.toBe(1);
      expect(mergeDaemon).toHaveBeenCalledTimes(2);

      const finalRow = (await db.execute(
        "SELECT state, merge_attempts, merge_acked_at FROM gateway_hook_receipt_completion WHERE message_id = 'm_after'",
      )).rows[0];
      expect(finalRow).toMatchObject({
        state: "completed",
        merge_attempts: 2,
        merge_acked_at: 1_700_000_090_000,
      });
    } finally {
      await Promise.all([p1.close(), p2.close()]);
    }
  });

  it("losing dispatcher on distinct client never abandons an exhausted receipt while final merge RPC is in flight", async () => {
    const wrapDistinctClient = (inner: Client): Client =>
      new Proxy(inner, {
        get(target, prop, receiver) {
          const value = Reflect.get(target, prop, receiver);
          return typeof value === "function" ? value.bind(target) : value;
        },
      });

    // Coordinate both distinct clients so both read merge_attempts=1 before either reserves attempt 2.
    let receiptReadsAtOne = 0;
    let releaseBothReads!: () => void;
    const bothRead = new Promise<void>((resolve) => {
      releaseBothReads = resolve;
    });
    let barrierArmed = false;

    const wrapBarrierClient = (inner: Client): Client =>
      new Proxy(inner, {
        get(target, prop, receiver) {
          if (prop === "execute") {
            return async (...args: Parameters<Client["execute"]>) => {
              const res = await target.execute(...args);
              const arg = args[0] as string | { sql?: string };
              const sql = typeof arg === "string" ? arg : arg.sql ?? "";
              if (
                barrierArmed
                && sql.includes("FROM gateway_hook_receipt_completion")
                && sql.includes("WHERE message_id = ?")
              ) {
                receiptReadsAtOne += 1;
                if (receiptReadsAtOne >= 2) releaseBothReads();
                await bothRead;
              }
              return res;
            };
          }
          const value = Reflect.get(target, prop, receiver);
          return typeof value === "function" ? value.bind(target) : value;
        },
      });

    const clientA = wrapBarrierClient(wrapDistinctClient(db));
    const clientB = wrapBarrierClient(wrapDistinctClient(db));

    let releaseFinalMerge!: () => void;
    let finalMergeStarted!: () => void;
    const finalMergeReady = new Promise<void>((resolve) => {
      finalMergeStarted = resolve;
    });
    let calls = 0;
    const mergeDaemon = vi.fn(async () => {
      calls += 1;
      if (calls === 1) throw new Error("transient_attempt_1");
      finalMergeStarted();
      await new Promise<void>((resolve) => {
        releaseFinalMerge = resolve;
      });
    });

    const baseOptions = {
      execute: vi.fn(async (request: HookAfterReceiptRequest) => ({
        invocationId: request.invocationId,
        metadata: { distinctClientRace: true },
        executedBy: [],
      })),
      mergeDaemon,
      now: () => 1_700_000_095_000,
      retryInitialDelayMs: 60_000,
      retryMaxDelayMs: 60_000,
      maxMergeAttempts: 2,
    };

    const procA = new AfterReceiptProcessor(clientA, baseOptions);
    const procB = new AfterReceiptProcessor(clientB, baseOptions);
    try {
      // Attempt 1 fails transiently -> merge_attempts=1, state=merge_pending.
      await expect(procA.accept(accepted)).resolves.toBe("pending");
      expect(mergeDaemon).toHaveBeenCalledTimes(1);

      // Arm barrier so procA and procB both read receipt with merge_attempts=1 simultaneously,
      // then race on the durable in-flight lease / reserveReceiptMergeAttempt(m_after, 2).
      barrierArmed = true;
      const runA = procA.retryPending();
      const runB = procB.retryPending();
      await finalMergeReady;

      // Give the losing dispatcher time to hit the lease check and join the winner (never abandon).
      await new Promise((r) => setTimeout(r, 20));

      const midRow = (await db.execute(
        "SELECT state, merge_attempts, merge_acked_at, last_error FROM gateway_hook_receipt_completion WHERE message_id = 'm_after'",
      )).rows[0];
      expect(midRow).toMatchObject({
        state: "merge_pending",
        merge_attempts: 2,
        merge_acked_at: null,
      });

      // Now release the winning dispatcher's final merge RPC -> both winner and joined loser complete cleanly!
      releaseFinalMerge();
      const [resA, resB] = await Promise.all([runA, runB]);
      expect(resA).toBe(1);
      expect(resB).toBe(1);
      expect(mergeDaemon).toHaveBeenCalledTimes(2);

      const finalRow = (await db.execute(
        "SELECT state, merge_attempts, merge_acked_at FROM gateway_hook_receipt_completion WHERE message_id = 'm_after'",
      )).rows[0];
      expect(finalRow).toMatchObject({
        state: "completed",
        merge_attempts: 2,
        merge_acked_at: 1_700_000_095_000,
      });
    } finally {
      await Promise.all([procA.close(), procB.close()]);
    }
  });

  it("staggered distinct client entering AFTER winner reserves final attempt joins winner instead of abandoning, while dead-owner stale lease still recovers", async () => {
    const wrapDistinctClient = (inner: Client): Client =>
      new Proxy(inner, {
        get(target, prop, receiver) {
          const value = Reflect.get(target, prop, receiver);
          return typeof value === "function" ? value.bind(target) : value;
        },
      });

    const clientA = wrapDistinctClient(db);
    const clientB = wrapDistinctClient(db);

    let releaseFinalMerge!: () => void;
    let finalMergeStarted!: () => void;
    const finalMergeReady = new Promise<void>((resolve) => {
      finalMergeStarted = resolve;
    });
    let calls = 0;
    const mergeDaemon = vi.fn(async () => {
      calls += 1;
      if (calls === 1) throw new Error("transient_attempt_1");
      finalMergeStarted();
      await new Promise<void>((resolve) => {
        releaseFinalMerge = resolve;
      });
    });

    const baseOptions = {
      execute: vi.fn(async (request: HookAfterReceiptRequest) => ({
        invocationId: request.invocationId,
        metadata: { staggeredTwoClient: true },
        executedBy: [],
      })),
      mergeDaemon,
      now: () => 1_700_000_099_000,
      retryInitialDelayMs: 60_000,
      retryMaxDelayMs: 60_000,
      maxMergeAttempts: 2,
    };

    const procA = new AfterReceiptProcessor(clientA, baseOptions);
    const procB = new AfterReceiptProcessor(clientB, baseOptions);
    try {
      // Attempt 1 fails transiently -> merge_attempts=1, state=merge_pending.
      await expect(procA.accept(accepted)).resolves.toBe("pending");
      expect(mergeDaemon).toHaveBeenCalledTimes(1);

      // procA enters FIRST, reserves final attempt (merge_attempts=2), and holds mergeDaemon open.
      const runA = procA.retryPending();
      await finalMergeReady;

      // Verify durable merge_attempts is ALREADY at cap (2) BEFORE procB even enters!
      const preB = (await db.execute(
        "SELECT state, merge_attempts FROM gateway_hook_receipt_completion WHERE message_id = 'm_after'",
      )).rows[0];
      expect(preB).toMatchObject({ state: "merge_pending", merge_attempts: 2 });

      // Staggered procB enters AFTER procA already reserved attempt 2.
      // procB MUST observe procA's live in-flight lease and join procA's completion (NEVER abandon!).
      const runB = procB.retryPending();
      // Give procB a couple microtask ticks to reach the lease check.
      await new Promise((r) => setTimeout(r, 20));

      const duringRow = (await db.execute(
        "SELECT state, merge_attempts, merge_acked_at FROM gateway_hook_receipt_completion WHERE message_id = 'm_after'",
      )).rows[0];
      expect(duringRow).toMatchObject({
        state: "merge_pending",
        merge_attempts: 2,
        merge_acked_at: null,
      });

      // Release procA's final merge RPC -> BOTH procA and staggered procB observe completion!
      releaseFinalMerge();
      await expect(runA).resolves.toBe(1);
      await expect(runB).resolves.toBe(1);
      expect(mergeDaemon).toHaveBeenCalledTimes(2);

      const finalRow = (await db.execute(
        "SELECT state, merge_attempts, merge_acked_at FROM gateway_hook_receipt_completion WHERE message_id = 'm_after'",
      )).rows[0];
      expect(finalRow).toMatchObject({
        state: "completed",
        merge_attempts: 2,
        merge_acked_at: 1_700_000_099_000,
      });

      // Crash recovery: a stale lease row left by a dead owner on an exhausted receipt is reclaimed
      // cleanly so a surviving processor abandons it with zero extra RPCs.
      await db.execute({
        sql: `INSERT INTO gateway_hook_receipt_completion
              (message_id, invocation_id, state, claimed_at, completed_at, metadata_patch_json, executed_by_json, last_error, attempts, merge_attempts)
              VALUES ('m_crashed_owner', 'inv_crash', 'merge_pending', 1000, 1001, '{"crashed":true}', '[]', NULL, 1, 2)`,
        args: [],
      });
      await db.execute({
        sql: `INSERT INTO gateway_hook_receipt_merge_inflight (message_id, owner_id, pid, acquired_at)
              VALUES ('m_crashed_owner', 'ar_999999_dead_owner', 999999, 1001)`,
        args: [],
      });
      mergeDaemon.mockClear();
      await expect(procB.retryPending()).resolves.toBe(0);
      expect(mergeDaemon).not.toHaveBeenCalled();

      const crashedRow = (await db.execute(
        "SELECT state, merge_attempts FROM gateway_hook_receipt_completion WHERE message_id = 'm_crashed_owner'",
      )).rows[0];
      expect(crashedRow).toMatchObject({ state: "abandoned", merge_attempts: 2 });
    } finally {
      await Promise.all([procA.close(), procB.close()]);
    }
  });

  it("reclaims stale same-process lease after injected release DELETE failure without restart (same owner and distinct handle)", async () => {
    let failLeaseDelete = true;
    const flakyClient = new Proxy(db, {
      get(target, prop, receiver) {
        if (prop === "execute") {
          return async (...args: Parameters<Client["execute"]>) => {
            const arg = args[0] as string | { sql?: string };
            const sql = typeof arg === "string" ? arg : arg.sql ?? "";
            if (failLeaseDelete && sql.includes("DELETE FROM gateway_hook_receipt_merge_inflight")) {
              throw Object.assign(new Error("database is locked"), { code: "SQLITE_BUSY" });
            }
            return target.execute(...args);
          };
        }
        const value = Reflect.get(target, prop, receiver);
        return typeof value === "function" ? value.bind(target) : value;
      },
    });
    const distinctClient = new Proxy(db, {
      get(target, prop, receiver) {
        const value = Reflect.get(target, prop, receiver);
        return typeof value === "function" ? value.bind(target) : value;
      },
    });

    let calls = 0;
    const mergeDaemon = vi.fn(async () => {
      calls += 1;
      if (calls <= 2) throw new Error(`transient_attempt_${calls}`);
    });
    const opts = {
      execute: vi.fn(async (request: HookAfterReceiptRequest) => ({
        invocationId: request.invocationId,
        metadata: { releaseRetry: true },
        executedBy: [],
      })),
      mergeDaemon,
      now: () => 1_700_000_110_000,
      retryInitialDelayMs: 60_000,
      retryMaxDelayMs: 60_000,
      maxMergeAttempts: 4,
    };

    const procA = new AfterReceiptProcessor(flakyClient, opts);
    const procB = new AfterReceiptProcessor(distinctClient, opts);
    try {
      // Attempt 1 fails transiently AND release DELETE fails with SQLITE_BUSY -> stale row remains in table.
      await expect(procA.accept(accepted)).resolves.toBe("pending");
      const staleAfter1 = (await db.execute(
        "SELECT COUNT(*) AS cnt FROM gateway_hook_receipt_merge_inflight WHERE message_id = 'm_after'",
      )).rows[0];
      expect(Number(staleAfter1?.cnt ?? 0)).toBe(1);

      // Clear DELETE fault: SAME owner (procA) MUST reclaim its own stale lease without restart!
      failLeaseDelete = false;
      await expect(procA.retryPending()).resolves.toBe(0);
      expect(mergeDaemon).toHaveBeenCalledTimes(2);

      // Re-inject DELETE fault on procA, fail attempt 2, leaving stale row owned by still-alive procA:
      failLeaseDelete = true;
      await db.execute({
        sql: `INSERT OR REPLACE INTO gateway_hook_receipt_merge_inflight (message_id, owner_id, pid, acquired_at)
              VALUES ('m_after', (SELECT owner_id FROM gateway_hook_receipt_merge_inflight LIMIT 1), ?, 1000)`,
        args: [process.pid],
      }).catch(() => undefined);
      // Force a stale row owned by procA's PID/live owner (no inFlight promise).
      failLeaseDelete = false;
      await db.execute({
        sql: `INSERT OR REPLACE INTO gateway_hook_receipt_merge_inflight (message_id, owner_id, pid, acquired_at)
              VALUES ('m_after', 'ar_same_pid_stale', ?, 1000)`,
        args: [process.pid],
      });

      // Distinct handle (procB) in the SAME process MUST reclaim the stale same-PID lease and complete attempt 3!
      await expect(procB.retryPending()).resolves.toBe(1);
      expect(mergeDaemon).toHaveBeenCalledTimes(3);

      const finalRow = (await db.execute(
        "SELECT state, merge_attempts FROM gateway_hook_receipt_completion WHERE message_id = 'm_after'",
      )).rows[0];
      expect(finalRow).toMatchObject({ state: "completed", merge_attempts: 3 });
    } finally {
      await Promise.all([procA.close(), procB.close()]);
    }
  });
});
