import { createClient } from "@libsql/client";
import { randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import { removeTempPath } from "../../test/removeTempPath";
import { canonicalRuntimes } from "../read/canonical";
import { GatewayChangeBus } from "../store/changeBus";
import { migrateGatewayStore } from "../store/migrations";
import { applyGatewayDurableTestSchema, mirrorTestProjectionEvent } from "../store/tests/durableTestSchema";
import { createRuntimeSnapshotSource } from "../agui/runtimeSnapshots";
import { applyCanonicalProjection, type CanonicalProjectionEvent } from "./apply";
import { type ProjectionFrame } from "./consumer";
import { GatewayProjectionService } from "./service";
import { parseRuntimeSupervisionReport, readStoredSupervisionReport } from "./supervisionReport";

const paths: string[] = [];
const testDb = () => {
  const path = join(tmpdir(), `nexus-supervision-${randomUUID()}.db`);
  paths.push(path);
  return createClient({ url: `file:${path}` });
};
afterEach(async () => { await Promise.all(paths.splice(0).map(path => removeTempPath(path))); });
const report = (revision = 1) => ({
  revision, state: "backoff", restartAttempts: 2, attemptLimit: 5,
  updatedAtMs: 1_800_000_000_000, nextRetryAtMs: 1_800_000_000_250, reason: "unexpected_exit",
});
const event = (seq: number, kind: CanonicalProjectionEvent["kind"], payload: unknown): CanonicalProjectionEvent => ({
  eventId: `supervision:${seq}`, daemonEpoch: "supervision-epoch", seq, occurredAt: seq, version: 1, kind, payload,
});
const runtime = () => ({
  runtimeId: "r_supervision", agentId: "a_supervision", sessionId: "r_supervision",
  harness: "claude", active: false, presence: "offline", transport: "pty",
  modelReport: JSON.parse(readFileSync(resolve("../core/crates/nexus-contracts/fixtures/runtime.telemetry.json"), "utf8")).modelReport,
});
const change = (revision = 1) => ({ agentId: "a_supervision", runtimeId: "r_supervision", supervisionReport: report(revision) });

describe("runtime supervision projection", () => {
  it("rejects additional report-only payload fields before advancing projection cursor", async () => {
    const db = testDb();
    try {
      await migrateGatewayStore(db);
      await applyGatewayDurableTestSchema(db);
      await applyCanonicalProjection(db, event(1, "runtime.upserted", runtime()));
      await expect(applyCanonicalProjection(db, event(2, "runtime.supervision.changed", {
        ...change(), presence: "online", active: true,
      }))).rejects.toThrow();
      expect((await db.execute("SELECT last_seq FROM gateway_projection_cursors WHERE consumer_id = 'daemon'")).rows)
        .toMatchObject([{ last_seq: 1 }]);
    } finally { db.close(); }
  });

  it("wakes canonical runtime caches and authorized snapshots after a report-only commit", async () => {
    const db = testDb();
    const bus = new GatewayChangeBus();
    let push!: (frame: ProjectionFrame) => void;
    const ack = vi.fn(async () => undefined);
    const service = new GatewayProjectionService(db, {
      ready: Promise.resolve(), subscribeProjections(h) { push = h.onFrame; return () => {}; }, ackProjection: ack, close() {},
    }, bus);
    const source = createRuntimeSnapshotSource({ changeBus: bus, fetchHandler: async () => Response.json({
      agentId: "a_supervision", runtimes: await canonicalRuntimes(db, { includeStopped: true }),
    }) });
    const snapshots: Array<{ runtimes?: Array<{ active?: boolean; presence?: string; supervisionReport?: unknown }> }> = [];
    try {
      await migrateGatewayStore(db);
      await applyGatewayDurableTestSchema(db);
      await service.start();
      const subscription = source.subscribe(new Request("http://localhost/api/agui/ws"), "supervision", "a_supervision", frame => { snapshots.push(frame as never); });
      await subscription.ready;
      const initialEvent = event(1, "runtime.upserted", runtime());
      await mirrorTestProjectionEvent(db, initialEvent as never);
      push({ t: "projection", event: initialEvent });
      await vi.waitFor(() => expect(snapshots.at(-1)?.runtimes).toHaveLength(1));
      const runtimeRevision = bus.revision("runtime:r_supervision");
      const agentRevision = bus.revision("agent-runtimes:a_supervision");
      await db.execute({
        sql: "UPDATE core_shared_runtime_status_v1 SET supervision_revision = 4, supervision_report_json = ? WHERE runtime_id = 'r_supervision'",
        args: [JSON.stringify(report(4))],
      });
      push({ t: "projection", event: event(2, "runtime.supervision.changed", change(4)) });
      await vi.waitFor(() => expect(snapshots.at(-1)?.runtimes?.[0]?.supervisionReport).toEqual(report(4)));
      expect(snapshots.at(-1)?.runtimes?.[0]).toMatchObject({ active: false, presence: "offline" });
      expect(bus.revision("runtime:r_supervision")).toBe(runtimeRevision + 1);
      expect(bus.revision("agent-runtimes:a_supervision")).toBe(agentRevision + 1);
      expect(ack).toHaveBeenCalledTimes(2);
    } finally { source.close(); await service.close(); db.close(); }
  });
});

describe("bounded supervision observations", () => {
  it.each([
    { revision: 0 }, { revision: Number.MAX_SAFE_INTEGER + 1 },
    { restartAttempts: -1 }, { restartAttempts: 0x1_0000_0000 }, { attemptLimit: 0 },
    { updatedAtMs: -1 }, { nextRetryAtMs: Number.MAX_SAFE_INTEGER + 1 },
    { state: "online" }, { reason: "secret123" }, { state: "watching" }, { secret123: "payload" },
  ])("rejects malformed or freeform diagnostics %j", patch => {
    expect(() => parseRuntimeSupervisionReport({ ...report(), ...patch })).toThrow();
  });
  it("validates stored revision/report pairs and legacy absence", () => {
    expect(readStoredSupervisionReport(0, null)).toBeUndefined();
    expect(readStoredSupervisionReport(1, JSON.stringify(report()))).toEqual(report());
    expect(() => readStoredSupervisionReport(2, JSON.stringify(report()))).toThrow("revision mismatch");
    expect(() => readStoredSupervisionReport(0, JSON.stringify(report()))).toThrow();
  });
});
