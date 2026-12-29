import { createClient } from "@libsql/client";
import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import { removeTempPath } from "../../test/removeTempPath";
import { migrateGatewayStore } from "../store/migrations";
import { applyDurableHooksTestSchema } from "./test-fixtures/durableHooksSchema";
import { ProcessingPipeline } from "./processingPipeline";
import { prepareProcessing, ProcessingAdapterError } from "./processingAdapter";
import { ProcessingStore } from "./processingStore";
import { nextProcessingRetry, processingLimits, type ProcessingOptionalExecutor } from "./processingTypes";

describe("direct optional work pipeline", () => {
  const clients: ReturnType<typeof createClient>[] = [];
  const paths: string[] = [];
  const pipelines: ProcessingPipeline[] = [];

  async function testStore() {
    const dbPath = join(tmpdir(), `nexus-pipeline-${randomUUID()}.db`);
    const db = createClient({ url: `file:${dbPath}` });
    clients.push(db);
    paths.push(dbPath);
    await migrateGatewayStore(db);
    await applyDurableHooksTestSchema(db);
    return { db, store: new ProcessingStore(db) };
  }

  afterEach(async () => {
    for (const pipeline of pipelines.splice(0)) await pipeline.close();
    for (const client of clients.splice(0)) client.close();
    await Promise.all(paths.splice(0).map((dbPath) => removeTempPath(dbPath)));
  });

  it("exposes a joined shutdown contract, not an event subscriber", () => {
    expect(typeof ProcessingPipeline.prototype.close).toBe("function");
    expect(typeof ProcessingPipeline.prototype.wake).toBe("function");
    expect("open" in ProcessingPipeline.prototype).toBe(false);
  });
  it("caps backoff without a ten-attempt terminal cutoff", () => {
    const limits = processingLimits({ retryBaseMs: 1, retryMaxMs: 10 });
    expect(nextProcessingRetry(50, 100, limits)).toBe(110);
    expect(() => processingLimits({ workerSlots: 9 })).toThrow(ProcessingAdapterError);
  });
  it("retries transient SQLITE_FULL on handoff persistence with backoff without latching integrity_failure or marking handoff terminal", async () => {
    const { store } = await testStore();
    const request = {
      protocol: "nexus.processing/v1" as const,
      event: "agent.output" as const,
      requestId: "req_1",
      invocationId: "work_pipe_1",
      generation: "gen-1",
      binding: { agentId: "agent_1", runtimeId: "rt_1", sessionId: "sess_1" },
      document: { kind: "text" as const, data: { text: "hello" } },
    };
    await store.admit(request);
    const prepared = await prepareProcessing(request, null);
    await store.savePrepared("work_pipe_1", prepared);
    await store.finish(
      {
        protocol: "nexus.processing/v1",
        requestId: "req_finish",
        invocationId: "work_pipe_1",
        generation: "gen-1",
        binding: request.binding,
        preparedDigest: prepared.preparedDigest,
        core: { kind: "stored", receipt: { messageId: "work_pipe_1", committed: true } },
      },
      { identity: "recorder", generation: "v1" },
      true,
    );

    let executed = 0;
    const executor: ProcessingOptionalExecutor = {
      destination: { identity: "recorder", generation: "v1" },
      execute: async () => { executed += 1; },
      close: async () => {},
    };
    let remainingStorageFailures = 2;
    let releaseRecovery!: () => void;
    const recoveryGate = new Promise<void>((resolve) => {
      releaseRecovery = resolve;
    });
    const origUpdate = store.updateHandoff.bind(store);
    vi.spyOn(store, "updateHandoff").mockImplementation(async (id, patch) => {
      if (patch.state === "completed") {
        if (remainingStorageFailures > 0) {
          remainingStorageFailures -= 1;
          throw Object.assign(
            new Error("SQLITE_FULL at /var/nexus/gateway.db SQL: UPDATE processing_handoffs SET body = 'secret'"),
            { code: "SQLITE_FULL" },
          );
        }
        await recoveryGate;
      }
      return origUpdate(id, patch);
    });

    const pipeline = new ProcessingPipeline(store, [executor], () => 1_700_000_000_000, {
      retryInitialDelayMs: 10,
      retryMaxDelayMs: 40,
    });
    pipelines.push(pipeline);
    pipeline.wake();

    await expect.poll(() => pipeline.health().status).toBe("degraded");
    expect(pipeline.error).toBeUndefined();
    expect(pipeline.health()).toMatchObject({
      status: "degraded",
      lastError: "sqlite_full",
      since: 1_700_000_000_000,
    });
    const serialized = JSON.stringify(pipeline.health());
    expect(serialized).not.toContain("/var/nexus/gateway.db");
    expect(serialized).not.toContain("UPDATE processing_handoffs");
    expect(serialized).not.toContain("secret");

    releaseRecovery();
    await expect.poll(async () => (await store.listHandoffs())[0]?.state).toBe("completed");
    expect(pipeline.error).toBeUndefined();
    expect(pipeline.health()).toEqual({
      status: "ok",
      lastError: null,
      since: null,
      consecutiveFailures: 0,
    });
    expect(executed).toBeGreaterThanOrEqual(1);
  });
  it("cancels active storage retry timer cleanly on close()", async () => {
    const { store } = await testStore();
    vi.spyOn(store, "listHandoffs").mockRejectedValue(
      Object.assign(new Error("SQLITE_IOERR: disk I/O error"), { code: "SQLITE_IOERR" }),
    );
    const pipeline = new ProcessingPipeline(store, [], () => 1_700_000_000_000, {
      retryInitialDelayMs: 5_000,
      retryMaxDelayMs: 15_000,
    });
    pipelines.push(pipeline);
    pipeline.wake();
    await expect.poll(() => pipeline.health().status).toBe("degraded");
    expect(pipeline.health().lastError).toBe("sqlite_ioerr");

    const closeStart = Date.now();
    await pipeline.close();
    expect(Date.now() - closeStart).toBeLessThan(1_000);
    expect((pipeline as unknown as { backoffTimer?: unknown }).backoffTimer).toBeUndefined();
  });
});
