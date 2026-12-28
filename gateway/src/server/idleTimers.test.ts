// @vitest-environment node
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { createClient, type Client } from "@libsql/client";
import { afterEach, describe, expect, it, vi } from "vitest";
import { GatewayChangeBus } from "@server/store/changeBus";
import { createGatewayStore } from "@server/store/client";
import { applyGatewayDurableTestSchema } from "@server/store/tests/durableTestSchema";
import { migrateGatewayStore } from "@server/store/migrations";
import {
  PeerDeliveryFailureReporter,
  failureReportId,
  wakePeerDeliveryFailures,
} from "@server/peer/deliveryFailure";
import { insertPeerLink } from "@server/peer/store";
import { RecordingManager, type RecordingWorker } from "@server/recording/service";
import { GatewayProjectionService } from "@server/projection/service";
import type { ProjectionFrame } from "@server/projection/consumer";

const cleanups: Array<() => Promise<void>> = [];
afterEach(async () => {
  vi.useRealTimers();
  while (cleanups.length) {
    await cleanups.pop()!();
  }
});

function countQueries(db: Client): { count: () => number; reset: () => void } {
  let total = 0;
  const origExecute = db.execute.bind(db);
  const origBatch = db.batch.bind(db);
  vi.spyOn(db, "execute").mockImplementation((...args: Parameters<Client["execute"]>) => {
    total += 1;
    return origExecute(...args);
  });
  vi.spyOn(db, "batch").mockImplementation((...args: Parameters<Client["batch"]>) => {
    total += 1;
    return origBatch(...args);
  });
  return {
    count: () => total,
    reset: () => { total = 0; },
  };
}

describe("event-driven idle behavior", () => {
  it("PeerDeliveryFailureReporter executes zero DB queries while idle and wakes immediately on new failure", async () => {
    vi.useFakeTimers();
    const folder = await mkdtemp(join(tmpdir(), "peer-idle-"));
    const db = await createGatewayStore({ url: pathToFileURL(join(folder, "gateway.sqlite")).href });
    await applyGatewayDurableTestSchema(db);
    const link = await insertPeerLink(db, {
      node: "remote",
      direction: "outbound",
      approvalState: "approved",
      mode: "talk",
      token: "test-only-link-token",
      remoteNodeId: "12345678-1234-5234-9234-123456789abc",
    });

    const callRpcForGeneration = vi.fn(async () => ({ ok: true, messageId: "notif-1" }));
    const reporter = new PeerDeliveryFailureReporter({
      db: () => db,
      manager: {
        registerRpcHandler: () => undefined,
        onPeerConnected: () => () => undefined,
        callRpcForGeneration: callRpcForGeneration as never,
        localNodeName: "local",
      },
      commands: { submit: vi.fn(async () => ({ messageId: "notif-1" })) as never },
      localOperatorName: () => "operator",
    });
    cleanups.push(async () => {
      reporter.stop();
      db.close();
      await rm(folder, { recursive: true, force: true });
    });

    const queries = countQueries(db);
    reporter.start();
    await vi.waitFor(() => expect(queries.count()).toBeGreaterThan(0));
    queries.reset();

    await vi.advanceTimersByTimeAsync(120_000);
    expect(queries.count()).toBe(0);
    expect(vi.getTimerCount()).toBe(0);

    const fields = {
      deliveryId: "dm-1",
      remoteMessageId: "m-1",
      failedRecipientAgentId: "a-recv",
      originGeneration: link.generation,
      attempt: 1,
      errorCode: "receiver_delivery_failed" as const,
    };
    const reportId = failureReportId(fields);
    await db.execute({
      sql: `INSERT INTO gateway_peer_delivery_failures
        (report_id, link_id, node_id, generation, report_json, state, created_at)
        VALUES (?, ?, ?, ?, ?, 'pending', 1)`,
      args: [
        reportId,
        link.linkId,
        link.remoteNodeId ?? null,
        link.generation,
        JSON.stringify({ ...fields, reportId }),
      ],
    });

    wakePeerDeliveryFailures();
    await vi.waitFor(() => expect(callRpcForGeneration).toHaveBeenCalledTimes(1));

    queries.reset();
    await vi.advanceTimersByTimeAsync(120_000);
    expect(queries.count()).toBe(0);
    expect(vi.getTimerCount()).toBe(0);
  });

  it("PeerDeliveryFailureReporter schedules a one-shot retry only when a pending report fails", async () => {
    vi.useFakeTimers();
    const folder = await mkdtemp(join(tmpdir(), "peer-retry-"));
    const db = await createGatewayStore({ url: pathToFileURL(join(folder, "gateway.sqlite")).href });
    await applyGatewayDurableTestSchema(db);
    const link = await insertPeerLink(db, {
      node: "remote",
      direction: "outbound",
      approvalState: "approved",
      mode: "talk",
      token: "test-only-link-token",
      remoteNodeId: "12345678-1234-5234-9234-123456789abc",
    });

    const callRpcForGeneration = vi
      .fn<() => Promise<{ ok: boolean; messageId: string }>>()
      .mockRejectedValueOnce(new Error("offline"))
      .mockResolvedValueOnce({ ok: true, messageId: "notif-2" });

    const reporter = new PeerDeliveryFailureReporter({
      db: () => db,
      manager: {
        registerRpcHandler: () => undefined,
        onPeerConnected: () => () => undefined,
        callRpcForGeneration: callRpcForGeneration as never,
        localNodeName: "local",
      },
      commands: { submit: vi.fn(async () => ({ messageId: "notif-2" })) as never },
      localOperatorName: () => "operator",
    });
    cleanups.push(async () => {
      reporter.stop();
      db.close();
      await rm(folder, { recursive: true, force: true });
    });

    const fields = {
      deliveryId: "dm-2",
      remoteMessageId: "m-2",
      failedRecipientAgentId: "a-recv",
      originGeneration: link.generation,
      attempt: 1,
      errorCode: "receiver_delivery_failed" as const,
    };
    const reportId = failureReportId(fields);
    await db.execute({
      sql: `INSERT INTO gateway_peer_delivery_failures
        (report_id, link_id, node_id, generation, report_json, state, created_at)
        VALUES (?, ?, ?, ?, ?, 'pending', 1)`,
      args: [
        reportId,
        link.linkId,
        link.remoteNodeId ?? null,
        link.generation,
        JSON.stringify({ ...fields, reportId }),
      ],
    });

    reporter.start();
    await vi.waitFor(() => expect(callRpcForGeneration).toHaveBeenCalledTimes(1));
    expect(vi.getTimerCount()).toBe(1);

    await vi.advanceTimersByTimeAsync(5_000);
    await vi.waitFor(() => expect(callRpcForGeneration).toHaveBeenCalledTimes(2));
    await vi.waitFor(() => expect(vi.getTimerCount()).toBe(0));
  });

  it("RecordingManager executes zero DB queries while idle and wakes immediately on runtime events", async () => {
    vi.useFakeTimers();
    const root = await mkdtemp(join(tmpdir(), "recording-idle-"));
    const db = createClient({ url: ":memory:" });
    await applyGatewayDurableTestSchema(db);
    const changeBus = new GatewayChangeBus();
    const binding = { gateway: "http://127.0.0.1:4100", agentId: "a_one", sessionId: "s_one" };
    const createWorker = vi.fn((): RecordingWorker => ({
      exited: false,
      closed: Promise.resolve(),
      async request() {
        return { version: 1, binding, recordingId: "rec_1", state: "recording", error: null, receipt: null };
      },
      async close() { return; },
    }));

    const manager = new RecordingManager(
      { root, python: process.env.RECORDING_TEST_PYTHON ?? "python3" },
      binding.gateway,
      {
        db: () => db,
        changeBus,
        createWorker,
        credential: async () => ({
          token: "secret",
          expiresAt: Date.now() + 900_000,
          revoke: async () => undefined,
        }),
      },
    );
    cleanups.push(async () => {
      await manager.stop();
      db.close();
      await rm(root, { recursive: true, force: true });
    });

    await manager.start();
    const queries = countQueries(db);

    await vi.advanceTimersByTimeAsync(120_000);
    expect(queries.count()).toBe(0);
    expect(vi.getTimerCount()).toBe(0);
    expect(createWorker).toHaveBeenCalledTimes(0);

    await db.execute(
      "INSERT INTO core_shared_runtime_status_v1 (runtime_id, session_id, agent_id, status) VALUES ('r_one','s_one','a_one','online')",
    );
    changeBus.publish("runtimes");
    await vi.waitFor(() => expect(createWorker).toHaveBeenCalledTimes(1));
  });

  it("GatewayProjectionService executes zero DB queries while idle and reconciles on reconnect", async () => {
    vi.useFakeTimers();
    const db = createClient({ url: ":memory:" });
    await migrateGatewayStore(db);
    await applyGatewayDurableTestSchema(db);
    const fetchDurableAgentIds = vi.fn(async () => []);
    let onFrame: ((frame: ProjectionFrame | Record<string, unknown>) => void) | undefined;

    const service = new GatewayProjectionService(
      db,
      {
        ready: Promise.resolve(),
        subscribeProjections: (handlers) => {
          onFrame = handlers.onFrame;
          return () => undefined;
        },
        ackProjection: vi.fn(async () => undefined),
        close: vi.fn(),
      },
      new GatewayChangeBus(),
      {
        fetchDurableAgentIds,
        reconcileIntervalMs: 5_000,
        enableRetention: true,
        startupPruneDelayMs: 5_000,
        retention: {
          pruneIntervalMs: 60_000,
        },
      },
    );
    cleanups.push(async () => {
      await service.close();
      db.close();
    });

    await service.start();
    expect(fetchDurableAgentIds).toHaveBeenCalledTimes(1);
    const queries = countQueries(db);

    await vi.advanceTimersByTimeAsync(120_000);
    expect(queries.count()).toBe(0);
    expect(vi.getTimerCount()).toBe(0);
    expect(fetchDurableAgentIds).toHaveBeenCalledTimes(1);

    // Initial bootstrap frame marks the stream as connected without extra reconcile.
    onFrame?.({ t: "bootstrap.snapshot" });
    expect(fetchDurableAgentIds).toHaveBeenCalledTimes(1);

    // Subsequent bootstrap frame (reconnect) triggers member reconciliation.
    onFrame?.({ t: "bootstrap.snapshot" });
    await vi.waitFor(() => expect(fetchDurableAgentIds).toHaveBeenCalledTimes(2));

    // A durable event schedules exactly one one-shot retention prune timer.
    onFrame?.({
      t: "projection",
      event: {
        version: 1,
        daemonEpoch: "epoch-1",
        seq: 1,
        eventId: "evt-1",
        occurredAt: Date.now(),
        kind: "message.accepted",
        payload: {
          messageId: "msg-1",
          kind: "dm",
          scope: "dm",
          fromName: "alpha",
          toName: "beta",
          body: "hello",
          createdAt: Date.now(),
        },
      },
    });
    await vi.waitFor(() => expect(vi.getTimerCount()).toBe(1));
  });
});
