import { createClient } from "@libsql/client";
import { randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import { removeTempPath } from "../../test/removeTempPath";
import { canonicalRuntimes } from "../read/canonical";
import { GatewayChangeBus } from "../store/changeBus";
import { migrateGatewayStore, CURRENT_GATEWAY_SCHEMA_NAME, CURRENT_GATEWAY_SCHEMA_VERSION } from "../store/migrations";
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

function withoutSupervision(row: Record<string, unknown>) {
  const { supervision_revision: _revision, supervision_report_json: _json, ...rest } = row;
  return rest;
}

describe("runtime supervision projection", () => {
  it("applies report-only updates without changing native liveness, model evidence, or descriptor timestamps", async () => {
    const db = testDb();
    try {
      await migrateGatewayStore(db);
      await applyCanonicalProjection(db, event(1, "runtime.upserted", { ...runtime(), supervisionReport: report(3) }));
      const before = (await db.execute("SELECT * FROM runtime_descriptors")).rows[0]!;
      const { nextRetryAtMs: _backoffDeadline, ...reportFields } = report(4);
      const next = { ...reportFields, state: "restarting" };
      await applyCanonicalProjection(db, event(2, "runtime.supervision.changed", { ...change(), supervisionReport: next }));
      const after = (await db.execute("SELECT * FROM runtime_descriptors")).rows[0]!;
      expect(withoutSupervision(after)).toEqual(withoutSupervision(before));
      const [canonical] = await canonicalRuntimes(db, { includeStopped: true });
      expect(canonical).toMatchObject({
        active: false, presence: "offline", modelReport: runtime().modelReport,
      });
      expect(canonical?.supervisionReport).toStrictEqual(next);
      expect(after.supervision_revision).toBe(4);
    } finally { db.close(); }
  });

  it("ignores stale/equal revisions and stale owners, never creating runtimes from report-only facts", async () => {
    const db = testDb();
    try {
      await migrateGatewayStore(db);
      await applyCanonicalProjection(db, event(1, "runtime.upserted", { ...runtime(), supervisionReport: report(20) }));
      const before = (await db.execute("SELECT * FROM runtime_descriptors")).rows;
      await applyCanonicalProjection(db, event(2, "runtime.supervision.changed", change(19)));
      await applyCanonicalProjection(db, event(3, "runtime.supervision.changed", {
        ...change(20), supervisionReport: { ...report(20), state: "capped", nextRetryAtMs: undefined },
      }));
      await applyCanonicalProjection(db, event(4, "runtime.supervision.changed", { ...change(99), agentId: "a_obsolete" }));
      await applyCanonicalProjection(db, event(5, "runtime.supervision.changed", { ...change(100), runtimeId: "r_unknown" }));
      expect((await db.execute("SELECT * FROM runtime_descriptors")).rows).toEqual(before);
      expect((await db.execute("SELECT through_seq FROM projection_cursors")).rows[0]?.through_seq).toBe(5);
      await applyCanonicalProjection(db, event(6, "runtime.upserted", { ...runtime(), agentId: "a_obsolete", active: true }));
      expect((await db.execute("SELECT * FROM runtime_descriptors")).rows).toEqual(before);
    } finally { db.close(); }
  });

  it("hydrates every supervision state on stopped runtimes and retains reports across legacy upserts", async () => {
    const db = testDb();
    try {
      await migrateGatewayStore(db);
      let seq = 0;
      for (const state of ["watching", "restarting", "backoff", "capped", "disabled"]) {
        const supervisionReport = { ...report(++seq), state, nextRetryAtMs: state === "backoff" ? report().nextRetryAtMs : undefined };
        await applyCanonicalProjection(db, event(seq, "runtime.upserted", { ...runtime(), supervisionReport }));
        expect((await canonicalRuntimes(db, { includeStopped: true }))[0]?.supervisionReport).toEqual(supervisionReport);
      }
      await applyCanonicalProjection(db, event(++seq, "runtime.upserted", runtime()));
      expect((await canonicalRuntimes(db, { includeStopped: true }))[0]?.supervisionReport?.state).toBe("disabled");
      await applyCanonicalProjection(db, event(++seq, "runtime.upserted", { ...runtime(), active: true, supervisionReport: report(1) }));
      expect((await canonicalRuntimes(db, { includeStopped: true }))[0]).toMatchObject({ active: false, supervisionReport: { revision: 5 } });
    } finally { db.close(); }
  });

  it("rejects additional report-only payload fields before altering any descriptor", async () => {
    const db = testDb();
    try {
      await migrateGatewayStore(db);
      await applyCanonicalProjection(db, event(1, "runtime.upserted", runtime()));
      const before = (await db.execute("SELECT * FROM runtime_descriptors")).rows;
      await expect(applyCanonicalProjection(db, event(2, "runtime.supervision.changed", {
        ...change(), presence: "online", active: true,
      }))).rejects.toThrow();
      expect((await db.execute("SELECT * FROM runtime_descriptors")).rows).toEqual(before);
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
    const snapshots: any[] = [];
    try {
      await migrateGatewayStore(db);
      await service.start();
      const subscription = source.subscribe(new Request("http://localhost/api/agui/ws"), "supervision", "a_supervision", frame => { snapshots.push(frame); });
      await subscription.ready;
      push({ t: "projection", event: event(1, "runtime.upserted", runtime()) });
      await vi.waitFor(() => expect(snapshots.at(-1)?.runtimes).toHaveLength(1));
      const runtimeRevision = bus.revision("runtime:r_supervision");
      const agentRevision = bus.revision("agent-runtimes:a_supervision");
      push({ t: "projection", event: event(2, "runtime.supervision.changed", change(4)) });
      await vi.waitFor(() => expect(snapshots.at(-1)?.runtimes[0]?.supervisionReport).toEqual(report(4)));
      expect(snapshots.at(-1)?.runtimes[0]).toMatchObject({ active: false, presence: "offline" });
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

describe("v12 supervision migration", () => {
  it("upgrades v11 additively, rolling back new columns if its marker is ignored", async () => {
    const db = testDb();
    try {
      await migrateGatewayStore(db);
      await db.execute("INSERT INTO runtime_descriptors(runtime_id,agent_id,session_id,harness,mode,status,updated_at) VALUES('r','a','r','claude','headed','stopped',7)");
      await db.execute("ALTER TABLE runtime_descriptors DROP COLUMN supervision_revision");
      await db.execute("ALTER TABLE runtime_descriptors DROP COLUMN supervision_report_json");
      await db.execute("UPDATE gateway_schema_migrations SET version=11,name='hook_verdicts_v1'");
      await db.execute("CREATE TRIGGER ignore_supervision_marker BEFORE UPDATE ON gateway_schema_migrations BEGIN SELECT RAISE(IGNORE); END");
      const before = (await db.execute("SELECT * FROM runtime_descriptors")).rows;
      await expect(migrateGatewayStore(db)).rejects.toThrow();
      expect((await db.execute("PRAGMA table_info(runtime_descriptors)")).rows.map(row => row.name)).not.toContain("supervision_revision");
      expect((await db.execute("SELECT * FROM runtime_descriptors")).rows).toEqual(before);
      expect((await db.execute("SELECT version FROM gateway_schema_migrations")).rows[0]?.version).toBe(11);
      await db.execute("DROP TRIGGER ignore_supervision_marker");
      await migrateGatewayStore(db);
      await migrateGatewayStore(db);
      expect((await db.execute("SELECT version,name FROM gateway_schema_migrations")).rows).toEqual([
        expect.objectContaining({ version: CURRENT_GATEWAY_SCHEMA_VERSION, name: CURRENT_GATEWAY_SCHEMA_NAME }),
      ]);
      const after = (await db.execute("SELECT * FROM runtime_descriptors")).rows[0]!;
      expect(withoutSupervision(after)).toEqual(before[0]);
      expect(after.supervision_revision).toBe(0);
      expect(after.supervision_report_json).toBeNull();
    } finally { db.close(); }
  });

  it("refuses incompatible pre-existing supervision columns without advancing v11", async () => {
    const db = testDb();
    try {
      await migrateGatewayStore(db);
      await db.execute("ALTER TABLE runtime_descriptors DROP COLUMN supervision_report_json");
      await db.execute("ALTER TABLE runtime_descriptors ADD COLUMN supervision_report_json INTEGER");
      await db.execute("UPDATE gateway_schema_migrations SET version=11,name='hook_verdicts_v1'");
      const before = (await db.execute("SELECT type,name,sql FROM sqlite_master ORDER BY name")).rows;
      await expect(migrateGatewayStore(db)).rejects.toThrow("supervision_report_json");
      expect((await db.execute("SELECT version FROM gateway_schema_migrations")).rows[0]?.version).toBe(11);
      expect((await db.execute("SELECT type,name,sql FROM sqlite_master ORDER BY name")).rows).toEqual(before);
    } finally { db.close(); }
  });
});
