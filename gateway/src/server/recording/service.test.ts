// @vitest-environment node
import { afterEach, describe, expect, it, vi } from "vitest";
import { mkdtemp, mkdir, readFile, rm, unlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createClient } from "@libsql/client";
import { createServer } from "node:http";
import { migrateGatewayStore } from "../store/migrations";
import { applyGatewayDurableTestSchema, seedTestIdentity, seedTestRuntime } from "../store/tests/durableTestSchema";
import { currentBearer, issueBearerToken } from "../identity/bearer";
import { localOperatorCaller } from "../auth/webAuthMode";
import { Kind, Tier } from "@shared/types";
import { gatewayRecordingReader } from "./registry";
import { RecordingManager, attachGatewayRecording, type RecordingWorker } from "./service";
import { setIdentitiesPluginActive } from "../read/identitiesPluginPresence";
import { acquireRecordingRoot, RecordingError } from "./config";
const testPython = process.env.RECORDING_TEST_PYTHON ?? "python3";

const roots: string[] = [];
afterEach(async () => { await Promise.all(roots.splice(0).map(p => rm(p, { recursive: true, force: true }))); });
const binding = { gateway: "http://127.0.0.1:4100", agentId: "a_one", sessionId: "s_one" };
async function setup(options: { intervalMs?: number; now?: () => number; workerResult?: () => unknown; autoClose?: boolean } = {}) {
  const root = await mkdtemp(join(tmpdir(), "gateway-manager-")); roots.push(root);
  const db = createClient({ url: ":memory:" });
  await applyGatewayDurableTestSchema(db);
  await db.execute("INSERT INTO core_shared_runtime_status_v1 (runtime_id, session_id, agent_id, status) VALUES ('r_one','s_one','a_one','online')");
  const workers: Array<RecordingWorker & { finish(): void; ops: string[] }> = [];
  const revokes: string[] = [];
  const createWorker = vi.fn((_readOnly: boolean) => {
    let resolve!: () => void;
    let current = binding;
    const worker = { exited: false, closed: new Promise<void>(r => { resolve = r; }), ops: [] as string[],
      async request(op: string, fields?: Record<string, unknown>) {
        if (fields?.binding) current = fields.binding as typeof binding; worker.ops.push(op);
        if (options.workerResult && op !== "history") return options.workerResult();
        return op === "history" ? { version: 1, binding: current, recordingId: "nexus_fake", nativeVersion: null, records: [], before: null, after: null, has_before: false, has_after: false }
          : { version: 1, binding: current, recordingId: "nexus_fake", state: "recording", error: null, receipt: null };
      },
      async close() { worker.ops.push("close"); if (options.autoClose) worker.finish(); await worker.closed; },
      finish() { worker.exited = true; resolve(); },
    };
    workers.push(worker); return worker;
  });
  const manager = new RecordingManager({ root, python: testPython }, binding.gateway, {
    db: () => db, createWorker, intervalMs: 60_000, ...options,
    credential: async () => ({ token: "secret", expiresAt: Date.now() + 900_000, revoke: async () => { revokes.push("revoked"); } }),
  });
  return { root, manager, workers, revokes, createWorker, db };
}

describe("Gateway-owned recording manager", () => {
  it("stops admission and starts joining children when the lifetime root fence is lost", async () => {
    const f = await setup();
    try {
      await f.manager.start();
      await unlink(join(f.root, ".gateway-owner.fence"));
      await vi.waitFor(() => expect(f.workers[0]!.ops).toContain("close"));
      await expect(f.manager.history(binding, { cursor: null, direction: "before", limit: 1 })).rejects.toThrow("recording_unavailable");
      expect(f.workers).toHaveLength(1); expect(f.revokes).toEqual([]);
      expect(await f.manager.status(binding)).toMatchObject({ state: "error", error: "recording_root_owner_lost" });
      f.workers[0]!.finish(); await f.manager.stop();
    } finally { f.workers.forEach(w => w.finish()); await f.manager.stop(); f.db.close(); }
  });
  it("keeps retrying known source availability failures after ten consecutive outages", async () => {
    let now = Date.now();
    const f = await setup({ now: () => now, autoClose: true, workerResult: () => ({ version: 1, binding, state: "error", error: "source_unavailable" }) });
    try {
      await f.manager.start();
      for (let attempt = 1; attempt < 12; attempt++) {
        now += 30_000;
        await (f.manager as unknown as { reconcile(): Promise<void> }).reconcile();
      }
      expect(f.workers).toHaveLength(12);
      expect(await f.manager.status(binding)).toMatchObject({ state: "backoff", error: "source_unavailable" });
    } finally { await f.manager.stop(); f.db.close(); }
  });
  it("resets availability backoff after a successful worker status", async () => {
    let now = Date.now(); let unavailable = true;
    const f = await setup({ now: () => now, autoClose: true, workerResult: () => unavailable
      ? { version: 1, binding, state: "error", error: "source_unavailable" }
      : { version: 1, binding, state: "recording", error: null } });
    try {
      await f.manager.start();
      now += 30_000; await (f.manager as unknown as { reconcile(): Promise<void> }).reconcile();
      unavailable = false; now += 30_000; await (f.manager as unknown as { reconcile(): Promise<void> }).reconcile();
      unavailable = true; await (f.manager as unknown as { reconcile(): Promise<void> }).reconcile();
      const count = f.workers.length;
      now += 500; await (f.manager as unknown as { reconcile(): Promise<void> }).reconcile();
      expect(f.workers).toHaveLength(count + 1);
    } finally { await f.manager.stop(); f.db.close(); }
  });
  it("does not reset consecutive availability failures merely because a child is starting", async () => {
    let now = Date.now(); let state = "error";
    const f = await setup({ now: () => now, autoClose: true, workerResult: () => ({ version: 1, binding, state, error: state === "error" ? "source_unavailable" : null }) });
    try {
      await f.manager.start(); now += 30_000;
      await (f.manager as unknown as { reconcile(): Promise<void> }).reconcile();
      state = "starting"; now += 30_000;
      await (f.manager as unknown as { reconcile(): Promise<void> }).reconcile();
      state = "error"; await (f.manager as unknown as { reconcile(): Promise<void> }).reconcile();
      const count = f.workers.length;
      now += 500; await (f.manager as unknown as { reconcile(): Promise<void> }).reconcile();
      expect(f.workers).toHaveLength(count);
      now += 1500; await (f.manager as unknown as { reconcile(): Promise<void> }).reconcile();
      expect(f.workers).toHaveLength(count + 1);
    } finally { await f.manager.stop(); f.db.close(); }
  });
  it("refuses inconsistent successful or stopped states carrying a worker error", async () => {
    for (const state of ["starting", "recording", "stopped"]) {
      const f = await setup({ autoClose: true, workerResult: () => ({ version: 1, binding, state, error: state === "stopped" ? "native_integrity_fault" : "source_unavailable" }) });
      try {
        await f.manager.start();
        expect(await f.manager.status(binding)).toMatchObject({ state: "error", error: "recording_protocol_invalid" });
      } finally { await f.manager.stop(); f.db.close(); }
    }
  });
  it("refuses contradictory gap statuses without retrying a permanent integrity fault", async () => {
    for (const error of [null, "native_integrity_fault"]) {
      let now = Date.now();
      const f = await setup({ now: () => now, autoClose: true, workerResult: () => ({ version: 1, binding, state: "gap", error }) });
      try {
        await f.manager.start(); now += 30_000;
        await (f.manager as unknown as { reconcile(): Promise<void> }).reconcile();
        expect(f.workers).toHaveLength(1);
        expect(await f.manager.status(binding)).toMatchObject({ state: "error", error: "recording_protocol_invalid" });
      } finally { await f.manager.stop(); f.db.close(); }
    }
  });
  it("cancels root acquisition on stop without launching children or stealing the existing fence", async () => {
    const f = await setup(); const existing = await acquireRecordingRoot(f.root, binding.gateway, testPython);
    const starting = f.manager.start();
    const failure = expect(starting).rejects.toThrow("recording_root_lock_cancelled");
    try {
      await f.manager.stop(); await failure;
      expect(f.workers).toHaveLength(0); existing.assertHeld();
    } finally { await existing(); f.db.close(); }
  });
  it("does not retry a thrown protocol failure or an unknown worker failure", async () => {
    for (const error of ["recording_protocol_invalid", "unexpected_storage_fault"]) {
      let now = Date.now();
      const f = await setup({ now: () => now, autoClose: true, workerResult: () => { throw new RecordingError(error); } });
      try {
        await f.manager.start(); now += 30_000;
        await (f.manager as unknown as { reconcile(): Promise<void> }).reconcile();
        expect(f.workers).toHaveLength(1);
        expect(await f.manager.status(binding)).toMatchObject({ state: "error", error });
      } finally { await f.manager.stop(); f.db.close(); }
    }
  });
  it("keeps durable source gaps terminal instead of claiming recovered continuity", async () => {
    let now = Date.now();
    const f = await setup({ now: () => now, autoClose: true, workerResult: () => ({ version: 1, binding, state: "gap", error: "source_gap" }) });
    try {
      await f.manager.start(); now += 30_000;
      await (f.manager as unknown as { reconcile(): Promise<void> }).reconcile();
      expect(f.workers).toHaveLength(1);
      expect(await f.manager.status(binding)).toMatchObject({ state: "gap", error: "source_gap" });
    } finally { await f.manager.stop(); f.db.close(); }
  });
  it("joins children immediately on fence loss even while a status request is pending", async () => {
    const f = await setup();
    let resolve!: (value: unknown) => void;
    try {
      await f.manager.start();
      const request = vi.spyOn(f.workers[0]!, "request").mockImplementationOnce(() => new Promise(r => { resolve = r; }));
      f.manager.wake();
      await vi.waitFor(() => expect(request).toHaveBeenCalledWith("status"));
      await unlink(join(f.root, ".gateway-owner.fence"));
      await vi.waitFor(() => expect(f.workers[0]!.ops).toContain("close"));
      expect(f.revokes).toEqual([]);
    } finally {
      resolve?.({ version: 1, binding, state: "recording", error: null });
      f.workers.forEach(w => w.finish()); await f.manager.stop(); f.db.close();
    }
  });
  it("discovers exact canonical sessions and joins close before revoking or releasing ownership", async () => {
    const f = await setup();
    await f.manager.start();
    expect(f.createWorker).toHaveBeenCalledOnce();
    expect(await f.manager.status(binding)).toMatchObject({ state: "recording", binding });
    let done = false; const stop = f.manager.stop().then(() => { done = true; });
    await vi.waitFor(() => expect(f.workers[0]!.ops).toContain("close"));
    expect(done).toBe(false); expect(f.revokes).toEqual([]);
    await expect(acquireRecordingRoot(f.root, binding.gateway, testPython)).rejects.toThrow("owned");
    f.workers[0]!.finish(); await stop;
    const successor = await acquireRecordingRoot(f.root, binding.gateway, testPython); await successor();
    expect(f.revokes).toEqual(["revoked"]); f.db.close();
  });
  it("reports visible capacity rather than silently claiming fleet coverage", async () => {
    const f = await setup();
    for (let i = 0; i < 33; i++) await f.db.execute(`INSERT INTO core_shared_runtime_status_v1 (runtime_id, session_id, agent_id, status) VALUES ('r_${i}','s_${i}','a_${i}','online')`);
    await f.manager.start(); expect(f.workers).toHaveLength(32);
    expect(await f.manager.status(binding)).toMatchObject({ state: "capacity" });
    const stop = f.manager.stop(); f.workers.forEach(w => w.finish()); await stop; f.db.close();
  });
  it("fences late credential completion during stop without spawning", async () => {
    const root = await mkdtemp(join(tmpdir(), "gateway-late-")); roots.push(root);
    const db = createClient({ url: ":memory:" }); await applyGatewayDurableTestSchema(db);
    await db.execute("INSERT INTO core_shared_runtime_status_v1 (runtime_id, session_id, agent_id, status) VALUES ('r_one','s_one','a_one','online')");
    let release!: (value: { token: string; expiresAt: number; revoke(): Promise<void> }) => void;
    const credential = vi.fn(() => new Promise<{ token: string; expiresAt: number; revoke(): Promise<void> }>(r => { release = r; }));
    const createWorker = vi.fn(); const revoke = vi.fn(async () => {});
    const manager = new RecordingManager({ root, python: testPython }, binding.gateway, { db: () => db, credential, createWorker });
    const starting = manager.start(); await vi.waitFor(() => expect(credential).toHaveBeenCalled());
    const stopping = manager.stop(); release({ token: "secret", expiresAt: Date.now() + 900_000, revoke });
    await starting; await stopping;
    expect(createWorker).not.toHaveBeenCalled(); expect(revoke).toHaveBeenCalledOnce(); db.close();
  });
  it("caps history children independently and never sends start or token on read", async () => {
    const f = await setup(); await f.manager.start();
    const query = { cursor: null, direction: "before" as const, limit: 80 };
    const reads = Array.from({ length: 4 }, () => f.manager.history(binding, query));
    await expect(f.manager.history(binding, query)).rejects.toThrow("recording_read_capacity_reached");
    expect(f.createWorker.mock.calls.slice(1).every(call => call[0] === true)).toBe(true);
    await vi.waitFor(() => expect(f.workers[1]!.ops).toContain("close"));
    expect(f.workers[1]!.ops).toEqual(["history", "close"]);
    f.workers.slice(1).forEach(w => w.finish()); await Promise.all(reads);
    const stop = f.manager.stop(); f.workers[0]!.finish(); await stop; f.db.close();
  });
  it("does no configuration or credential work before listener readiness", async () => {
    const credential = vi.fn(); const server = createServer();
    const owner = attachGatewayRecording(server, { env: { NEXUS_RECORDING_ROOT: "/definitely/missing" }, credential });
    await owner.stop(); expect(credential).not.toHaveBeenCalled();
  });
  it("starts no worker or credential admission when recording is unconfigured", async () => {
    const server = createServer(); const credential = vi.fn(); const createWorker = vi.fn();
    const owner = attachGatewayRecording(server, { env: {}, credential, createWorker });
    server.emit("listening"); await owner.stop();
    expect(credential).not.toHaveBeenCalled(); expect(createWorker).not.toHaveBeenCalled();
  });
  it("rotates only after the previous child really closes, then revokes its credential", async () => {
    let now = Date.now(); const f = await setup({ now: () => now });
    await f.manager.start(); now += 11 * 60_000;
    f.manager.wake();
    await vi.waitFor(() => expect(f.workers[0]!.ops).toContain("close"));
    expect(f.workers).toHaveLength(1); expect(f.revokes).toEqual([]);
    f.workers[0]!.finish();
    await vi.waitFor(() => expect(f.workers).toHaveLength(2));
    expect(f.revokes).toEqual(["revoked"]);
    const stop = f.manager.stop(); f.workers.forEach(w => w.finish()); await stop; f.db.close();
  });
  it("admits only exact read-scoped external credentials and preserves their ACL and ownership", async () => {
    for (const [scopes, actor, expected] of [
      [["message:read", "agent:read"], "a_owner", true],
      [["message:read", "agent:read", "admin:*"], "a_owner", false],
      [["message:read", "agent:*"], "a_owner", false],
      [["message:read"], "a_owner", false],
      [["message:read", "agent:read"], "a_intruder", false],
    ] as const) {
      const root = await mkdtemp(join(tmpdir(), "gateway-token-")); roots.push(root);
      const tokenFile = join(root, "access-token"); const recordingRoot = join(root, "recordings");
      await mkdir(recordingRoot, { mode: 0o700 });
      const db = createClient({ url: ":memory:" }); await migrateGatewayStore(db); await applyGatewayDurableTestSchema(db);
      await seedTestIdentity(db, { agentId: "a_one", name: "one", owner: "default", role: "agent", tier: "agent", metadataJson: '{"ownerAgentId":"a_owner"}' });
      await seedTestRuntime(db, { runtimeId: "r_one", agentId: "a_one", sessionId: "s_one", harness: "claude", mode: "headed", status: "online" });
      const issued = await issueBearerToken({ actor: { ...localOperatorCaller(), name: "reader", agentId: actor, kind: Kind.Agent }, scopes: [...scopes] }, { db, now: Date.now });
      // Retain the non-admin actor tier: only exact owner/grant ACL may admit this token.
      await db.execute({ sql: "UPDATE gateway_credentials SET metadata_json = json_set(metadata_json, '$.actor_tier', ?) WHERE credential_id = ?", args: [Tier.Agent, issued.tokenId] });
      await writeFile(tokenFile, issued.accessToken, { mode: 0o600 });
      const createWorker = vi.fn(() => ({ exited: false, closed: Promise.resolve(), close: async () => {},
        request: async () => ({ version: 1, binding, recordingId: "nexus_fake", state: "recording", error: null, receipt: null }),
      }));
      const manager = new RecordingManager({ root: recordingRoot, python: testPython, tokenFile }, binding.gateway, {
        db: () => db, env: { NEXUS_WEB_AUTH_MODE: "remote-human" }, createWorker,
      });
      await manager.start();
      expect(createWorker.mock.calls.length).toBe(expected ? 1 : 0);
      expect(await manager.status(binding)).toMatchObject({ state: expected ? "recording" : "error" });
      await manager.stop();
      expect(await currentBearer(issued.accessToken, { db, now: Date.now })).not.toBeNull();
      expect((await db.execute("SELECT COUNT(*) AS n FROM gateway_credentials WHERE kind = 'bearer'")).rows[0]!.n).toBe(1);
      db.close();
    }
  });
  it("rejects invalid or already-aborted history queries before creating a child", async () => {
    const f = await setup(); await f.manager.start();
    await expect(f.manager.history(binding, { cursor: null, direction: "before", limit: 201 })).rejects.toThrow("recording_query_invalid");
    await expect(f.manager.history(binding, { cursor: "", direction: "before", limit: 1 })).rejects.toThrow("recording_query_invalid");
    await expect(f.manager.history(binding, { cursor: null, direction: "before", limit: 1 }, AbortSignal.abort())).rejects.toThrow("recording_read_aborted");
    expect(f.workers).toHaveLength(1);
    const stop = f.manager.stop(); f.workers[0]!.finish(); await stop; f.db.close();
  });
  it("coalesces discovery wakeups while a worker request is pending", async () => {
    vi.useFakeTimers();
    const f = await setup();
    try {
      await f.manager.start();
      let release!: (value: unknown) => void;
      vi.spyOn(f.workers[0]!, "request").mockImplementationOnce(() => new Promise(resolve => { release = resolve; }));
      const execute = vi.spyOn(f.db, "execute");
      f.manager.wake();
      await vi.advanceTimersByTimeAsync(100);
      f.manager.wake();
      f.manager.wake();
      expect(execute).toHaveBeenCalledTimes(1);
      release({ version: 1, binding, recordingId: "nexus_fake", state: "recording", error: null, receipt: null });
      await vi.advanceTimersByTimeAsync(0);
      expect(execute).toHaveBeenCalledTimes(2);
    } finally {
      const stop = f.manager.stop(); f.workers.forEach(w => w.finish()); await stop;
      f.db.close(); vi.useRealTimers();
    }
  });
  it("binds worker, manifest and HTTP registry to the configured HTTPS URL, not the listener alias", async () => {
    const dir = await mkdtemp(join(tmpdir(), "gateway-public-url-")); roots.push(dir);
    const root = join(dir, "recordings"); const python = join(dir, "python");
    await writeFile(python, `#!/bin/sh\nexec ${testPython} "$@"\n`, { mode: 0o700 });
    const db = createClient({ url: ":memory:" });
    await applyGatewayDurableTestSchema(db);
    await db.execute("INSERT INTO core_shared_runtime_status_v1 (runtime_id, session_id, agent_id, status) VALUES ('r_one','s_one','a_one','online')");
    const gateway = "https://canonical.example/nexus";
    const request = vi.fn(async (_op: string, fields?: Record<string, unknown>) => ({ version: 1, binding: fields?.binding, recordingId: "nexus_fake", state: "recording", error: null, receipt: null }));
    const server = createServer(); vi.spyOn(server, "address").mockReturnValue({ address: "127.0.0.1", family: "IPv4", port: 4100 });
    const owner = attachGatewayRecording(server, {
      env: { NEXUS_RECORDING_PYTHON: python, NEXUS_RECORDING_ROOT: root, NEXUS_RECORDING_GATEWAY_URL: gateway }, db: () => db,
      credential: async () => ({ token: "private", expiresAt: Date.now() + 900_000, revoke: async () => {} }),
      createWorker: () => ({ exited: false, closed: Promise.resolve(), close: async () => {}, request }),
    });
    try {
      server.emit("listening");
      await vi.waitFor(() => expect(gatewayRecordingReader()?.gateway).toBe(gateway));
      expect(request).toHaveBeenCalledWith("start", { binding: { ...binding, gateway }, token: "private" });
      expect(JSON.parse(await readFile(join(root, ".gateway-recording.json"), "utf8"))).toMatchObject({ gateway });
    } finally { await owner.stop(); db.close(); }
  });
  it("retries transient SQLITE_FULL/SQLITE_BUSY launch credential failures in backoff instead of marking the lane permanently terminal", async () => {
    let now = Date.now();
    let failStorage = true;
    const root = await mkdtemp(join(tmpdir(), "gateway-manager-storage-")); roots.push(root);
    const db = createClient({ url: ":memory:" });
    await applyGatewayDurableTestSchema(db);
    await db.execute("INSERT INTO core_shared_runtime_status_v1 (runtime_id, session_id, agent_id, status) VALUES ('r_one','s_one','a_one','online')");
    const workers: Array<RecordingWorker & { finish(): void }> = [];
    const manager = new RecordingManager({ root, python: testPython }, binding.gateway, {
      db: () => db,
      intervalMs: 60_000,
      now: () => now,
      credential: async () => {
        if (failStorage) {
          throw Object.assign(new Error("SQLITE_FULL: database or disk is full"), { code: "SQLITE_FULL" });
        }
        return { token: "secret", expiresAt: now + 900_000, revoke: async () => undefined };
      },
      createWorker: () => {
        let resolve!: () => void;
        const worker = {
          exited: false,
          closed: new Promise<void>(r => { resolve = r; }),
          async request() {
            return { version: 1, binding, recordingId: "nexus_fake", state: "recording", error: null, receipt: null };
          },
          async close() { worker.exited = true; resolve(); },
          finish() { worker.exited = true; resolve(); },
        };
        workers.push(worker);
        return worker;
      },
    });
    try {
      await manager.start();
      expect(await manager.status(binding)).toMatchObject({
        state: "backoff",
        error: "recording_storage_unavailable",
      });
      failStorage = false;
      now += 30_000;
      await (manager as unknown as { reconcile(): Promise<void> }).reconcile();
      expect(workers).toHaveLength(1);
      expect(await manager.status(binding)).toMatchObject({ state: "recording", error: null });
    } finally {
      workers.forEach(w => w.finish());
      await manager.stop();
      db.close();
    }
  });

  it("reconciles strictly by cached identities plugin presence (plugin active requires directory/session_id; plugin absent uses runtime_id)", async () => {
    const rootActive = await mkdtemp(join(tmpdir(), "gateway-id-active-")); roots.push(rootActive);
    const dbActive = createClient({ url: ":memory:" });
    await applyGatewayDurableTestSchema(dbActive);
    setIdentitiesPluginActive(dbActive, true);
    await dbActive.execute(
      "INSERT INTO core_shared_runtime_status_v1 (runtime_id, session_id, agent_id, status) VALUES ('s_only_rt', NULL, 'a_only_rt', 'online')",
    );
    const activeWorkers: Array<RecordingWorker & { finish(): void }> = [];
    const managerActive = new RecordingManager({ root: rootActive, python: testPython }, binding.gateway, {
      db: () => dbActive,
      intervalMs: 60_000,
      credential: async () => ({ token: "secret", expiresAt: Date.now() + 900_000, revoke: async () => {} }),
      createWorker: () => {
        let resolve!: () => void;
        const w = {
          exited: false,
          closed: new Promise<void>(r => { resolve = r; }),
          async request(_op: string, fields?: Record<string, unknown>) {
            return { version: 1, binding: fields?.binding ?? binding, recordingId: "nexus_fake", state: "recording", error: null, receipt: null };
          },
          async close() { w.exited = true; resolve(); },
          finish() { w.exited = true; resolve(); },
        };
        activeWorkers.push(w);
        return w;
      },
    });
    try {
      await managerActive.start();
      // Plugin active + missing identities_directory_v1 row -> MUST NOT fall back to runtime_id.
      expect(activeWorkers).toHaveLength(0);

      // Materializing identities_directory_v1 row -> reconciles the exact active_session_id lane.
      await dbActive.execute(
        "INSERT INTO identities_directory_v1 (agent_id, name, tier, active_session_id, updated_at) VALUES ('a_only_rt', 'only-rt', 'agent', 's_dir_1', 1)",
      );
      await (managerActive as unknown as { reconcile(): Promise<void> }).reconcile();
      expect(activeWorkers).toHaveLength(1);
      expect(
        await managerActive.status({ gateway: binding.gateway, agentId: "a_only_rt", sessionId: "s_dir_1" }),
      ).toMatchObject({ state: "recording" });
    } finally {
      activeWorkers.forEach(w => w.finish());
      await managerActive.stop();
      dbActive.close();
    }

    // Plugin absent -> Core-only path materializes lane via runtime_id without touching identities_directory_v1.
    const rootCore = await mkdtemp(join(tmpdir(), "gateway-id-absent-")); roots.push(rootCore);
    const dbCore = createClient({ url: ":memory:" });
    await dbCore.execute(
      "CREATE TABLE core_shared_runtime_status_v1 (runtime_id TEXT PRIMARY KEY, session_id TEXT, agent_id TEXT NOT NULL, status TEXT NOT NULL)",
    );
    await dbCore.execute(
      "INSERT INTO core_shared_runtime_status_v1 (runtime_id, session_id, agent_id, status) VALUES ('s_core_rt', NULL, 'a_core_rt', 'online')",
    );
    setIdentitiesPluginActive(dbCore, false);
    const coreWorkers: Array<RecordingWorker & { finish(): void }> = [];
    const managerCore = new RecordingManager({ root: rootCore, python: testPython }, binding.gateway, {
      db: () => dbCore,
      intervalMs: 60_000,
      credential: async () => ({ token: "secret", expiresAt: Date.now() + 900_000, revoke: async () => {} }),
      createWorker: () => {
        let resolve!: () => void;
        const w = {
          exited: false,
          closed: new Promise<void>(r => { resolve = r; }),
          async request(_op: string, fields?: Record<string, unknown>) {
            return { version: 1, binding: fields?.binding ?? binding, recordingId: "nexus_fake", state: "recording", error: null, receipt: null };
          },
          async close() { w.exited = true; resolve(); },
          finish() { w.exited = true; resolve(); },
        };
        coreWorkers.push(w);
        return w;
      },
    });
    try {
      await managerCore.start();
      expect(coreWorkers).toHaveLength(1);
      expect(
        await managerCore.status({ gateway: binding.gateway, agentId: "a_core_rt", sessionId: "s_core_rt" }),
      ).toMatchObject({ state: "recording" });
    } finally {
      coreWorkers.forEach(w => w.finish());
      await managerCore.stop();
      dbCore.close();
    }
  });
});
