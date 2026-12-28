import { createClient } from "@libsql/client";
import { readFileSync } from "node:fs";
import { resolve, join } from "node:path";
import { tmpdir } from "node:os";
import { randomUUID } from "node:crypto";
import { afterEach, describe, expect, it, vi } from "vitest";
import { removeTempPath } from "../../test/removeTempPath";
import { migrateGatewayStore } from "../store/migrations";
import { applyGatewayDurableTestSchema, mirrorTestProjectionEvent } from "../store/tests/durableTestSchema";
import { canonicalRuntimes } from "../read/canonical";
import { GatewayChangeBus } from "../store/changeBus";
import { getInMemoryProjectionGaps, getInMemoryProjectionQuarantine } from "./apply";
import { GatewayProjectionConsumer, type ProjectionFrame } from "./consumer";
import { GatewayProjectionService } from "./service";
import { createRuntimeSnapshotSource } from "../agui/runtimeSnapshots";

const runtime = () => JSON.parse(readFileSync(resolve("../core/crates/nexus-contracts/fixtures/runtime.telemetry.json"), "utf8"));
const paths: string[] = [];
const testDb = () => {
  const path = join(tmpdir(), `nexus-model-projection-${randomUUID()}.db`);
  paths.push(path);
  return createClient({ url: `file:${path}` });
};
afterEach(async () => { await Promise.all(paths.splice(0).map((path) => removeTempPath(path))); });
function frame(seq: number, revision: number | undefined, agent = "a_telemetry_fixture"): Extract<ProjectionFrame, { t: "projection" }> {
  const payload = runtime();
  payload.agentId = agent;
  if (revision === undefined) delete payload.modelReport;
  else payload.modelReport.reportRevision = revision;
  return {
    t: "projection",
    event: {
      version: 1,
      kind: "runtime.upserted",
      daemonEpoch: "model-epoch",
      eventId: `runtime:${seq}`,
      seq,
      occurredAt: seq,
      payload,
    },
  };
}

describe("canonical runtime model delivery", () => {
  it("wakes runtime snapshot subscribers on runtime upserts and cross-epoch identity events", async () => {
    const db = testDb();
    const bus = new GatewayChangeBus();
    let push!: (value: ProjectionFrame) => void;
    const ack = vi.fn(async () => undefined);
    const service = new GatewayProjectionService(db, {
      ready: Promise.resolve(),
      subscribeProjections(handlers) { push = handlers.onFrame; return () => {}; },
      ackProjection: ack,
      close() {},
    }, bus);
    const source = createRuntimeSnapshotSource({
      changeBus: bus,
      fetchHandler: async () => Response.json({
        agentId: "a_telemetry_fixture",
        runtimes: await canonicalRuntimes(db, { includeStopped: true }),
      }),
    });
    const snapshots: Array<{ runtimes?: Array<{ active?: boolean; modelReport?: { reportRevision?: number } }> }> = [];
    try {
      await migrateGatewayStore(db);
      await applyGatewayDurableTestSchema(db);
      await service.start();
      const subscription = source.subscribe(
        new Request("http://localhost/api/agui/ws"),
        "live1",
        "a_telemetry_fixture",
        (value) => { snapshots.push(value as never); },
      );
      await subscription.ready;

      const f1 = frame(1, 20);
      await mirrorTestProjectionEvent(db, f1.event as never);
      await db.execute({
        sql: "UPDATE core_shared_runtime_status_v1 SET model_report_revision = 20, model_report_json = ? WHERE runtime_id = ?",
        args: [JSON.stringify((f1.event.payload as { modelReport: unknown }).modelReport), (f1.event.payload as { runtimeId: string }).runtimeId],
      });
      push(f1);
      await vi.waitFor(() => expect(snapshots.at(-1)?.runtimes?.[0]?.modelReport?.reportRevision).toBe(20));

      push(frame(2, 10));
      await vi.waitFor(() => expect(ack).toHaveBeenCalledTimes(2));

      await db.execute({
        sql: "UPDATE core_shared_runtime_status_v1 SET status = 'stopped' WHERE agent_id = 'a_telemetry_fixture'",
        args: [],
      });
      push({
        t: "projection",
        event: {
          ...frame(3, undefined).event,
          daemonEpoch: "next-epoch",
          seq: 1,
          eventId: "next-epoch-identity",
          kind: "identity.upserted",
          payload: { agentId: "a_telemetry_fixture", name: "current" },
        },
      });
      await vi.waitFor(() => expect(snapshots.at(-1)?.runtimes?.[0]?.active).toBe(false));
      for (const snapshot of snapshots) {
        for (const row of snapshot.runtimes ?? []) {
          expect(row.modelReport?.reportRevision).toBe(20);
        }
      }
    } finally {
      source.close();
      await service.close();
      db.close();
    }
  });

  it("advances gateway_projection_cursors and ACKs valid runtime model frames without gaps", async () => {
    const db = testDb();
    try {
      await migrateGatewayStore(db);
      await applyGatewayDurableTestSchema(db);
      const ack = vi.fn(async () => undefined);
      const consumer = new GatewayProjectionConsumer(db, { ack });
      for (const f of [frame(1, 20), frame(2, 10), frame(3, 20), frame(4, undefined)]) {
        await consumer.handleFrame(f);
      }
      expect((await db.execute("SELECT last_seq FROM gateway_projection_cursors WHERE consumer_id = 'daemon'")).rows)
        .toMatchObject([{ last_seq: 4 }]);
      expect(ack.mock.calls).toHaveLength(4);
      expect(getInMemoryProjectionGaps(db)).toHaveLength(0);
    } finally {
      db.close();
    }
  });

  it("publishes runtime change keys after commit for canonical rereads and quarantines malformed model reports", async () => {
    const db = testDb();
    try {
      await migrateGatewayStore(db);
      await applyGatewayDurableTestSchema(db);
      const bus = new GatewayChangeBus();
      const reads: Array<ReturnType<typeof canonicalRuntimes>> = [];
      bus.subscribe("runtime:s_telemetry_fixture", () => {
        reads.push(canonicalRuntimes(db, { includeStopped: true }));
      });
      let push!: (value: ProjectionFrame) => void;
      const ack = vi.fn(async () => undefined);
      const service = new GatewayProjectionService(db, {
        ready: Promise.resolve(),
        subscribeProjections(h) { push = h.onFrame; return () => {}; },
        ackProjection: ack,
        close() {},
      }, bus);
      await service.start();
      const f1 = frame(1, 20);
      await mirrorTestProjectionEvent(db, f1.event as never);
      await db.execute({
        sql: "UPDATE core_shared_runtime_status_v1 SET model_report_revision = 20, model_report_json = ? WHERE runtime_id = ?",
        args: [JSON.stringify((f1.event.payload as { modelReport: unknown }).modelReport), (f1.event.payload as { runtimeId: string }).runtimeId],
      });
      push(f1);
      push(frame(2, 10));
      push(frame(3, 0));
      await service.close();
      expect(reads).toHaveLength(2);
      for (const rows of await Promise.all(reads)) {
        expect(rows[0]).toMatchObject({ modelReport: { reportRevision: 20 } });
      }
      expect(getInMemoryProjectionQuarantine(db)).toHaveLength(1);
      expect(ack.mock.calls.at(-1)).toEqual([{ daemonEpoch: "model-epoch", throughSeq: 3 }]);
    } finally {
      db.close();
    }
  });
});
