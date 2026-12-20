// @vitest-environment node
import { mkdtempSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { createClient, type Client } from "@libsql/client";
import { afterEach, describe, expect, it } from "vitest";

import { migrateGatewayStore } from "../store/migrations";
import { applyDurableHooksTestSchema } from "./test-fixtures/durableHooksSchema";
import { ProcessingService } from "./processingService";
import type { ProcessingDefinition } from "./processingTypes";

const dirs: string[] = [];
const clients: Client[] = [];
const services: ProcessingService[] = [];

function makeRequest(id = "work_1", lane = "s_1") {
  return {
    protocol: "nexus.processing/v1" as const,
    requestId: "req_1",
    invocationId: id,
    generation: "gen_hooks_cutover",
    event: "agent.output" as const,
    binding: { agentId: "a_1", runtimeId: "rt_1", sessionId: lane },
    document: { kind: "text" as const, data: { text: "hello" } },
  };
}

function makeFinish(prepared: any) {
  return {
    protocol: prepared.protocol,
    requestId: "finish_1",
    invocationId: prepared.invocationId,
    generation: prepared.generation,
    binding: prepared.binding,
    preparedDigest: prepared.preparedDigest,
    core: { kind: "stored" as const, receipt: { messageId: prepared.invocationId, committed: true } },
  };
}

async function createFixture() {
  const dir = mkdtempSync(join(tmpdir(), "processing-service-cutover-"));
  dirs.push(dir);
  const url = `file:${join(dir, "state.db")}`;
  const ownershipUrl = `file:${join(dir, "owner.db")}`;
  const db = createClient({ url });
  clients.push(db);
  await migrateGatewayStore(db);
  await applyDurableHooksTestSchema(db);
  const worker = join(dir, "worker.cjs");
  writeFileSync(
    worker,
    `let n=0;require('node:readline').createInterface({input:process.stdin}).on('line',line=>{const r=JSON.parse(line);const {protocol,requestId,invocationId,generation}=r;r.document.data.text='transformed:'+ ++n;process.stdout.write(JSON.stringify({protocol,requestId,invocationId,generation,result:{action:'replace',document:r.document}})+'\\n');});`,
  );
  const definition: ProcessingDefinition = {
    generation: "gen_hooks_cutover",
    events: ["agent.output"],
    transform: { command: [process.execPath, worker], generation: "gen_hooks_cutover" },
  };
  return { dir, url, ownershipUrl, db, definition };
}

afterEach(async () => {
  await Promise.all(services.splice(0).map((svc) => svc.close()));
  clients.splice(0).forEach((c) => c.close());
  dirs.splice(0).forEach((d) => rmSync(d, { recursive: true, force: true }));
});

describe("ProcessingService gateway_* cutover parity, restart, fence & rollback", () => {
  it("persists jobs/handoffs exclusively in gateway_processing_* tables and recovers cleanly across restart", async () => {
    const f = await createFixture();
    const target = { identity: "recorder", generation: "v1" };
    f.definition.optional = target;
    let deliveredHandoffs = 0;

    const svc1 = new ProcessingService({
      db: f.db,
      ownershipUrl: f.ownershipUrl,
      definitions: [f.definition],
      optionalExecutors: [
        {
          destination: target,
          execute: async () => {
            deliveredHandoffs += 1;
          },
          close: async () => {},
        },
      ],
    });
    services.push(svc1);
    await svc1.start();

    // Competing service on same ownershipUrl must be refused while svc1 holds gateway_processing_owner.
    const competing = new ProcessingService({
      db: f.db,
      ownershipUrl: f.ownershipUrl,
      definitions: [f.definition],
    });
    services.push(competing);
    await expect(competing.start()).rejects.toMatchObject({ code: "unavailable" });

    const prepared = await svc1.prepareJob(makeRequest("work_durable_1"));
    expect(prepared.resolution.document.data.text).toBe("transformed:1");

    // Verify stored exclusively in gateway_processing_jobs (legacy processing_jobs retired).
    expect(
      Number((await f.db.execute("SELECT COUNT(*) AS c FROM gateway_processing_jobs")).rows[0]?.c ?? 0),
    ).toBe(1);
    const legacyTable = await f.db.execute(
      "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'processing_jobs'",
    );
    expect(legacyTable.rows).toHaveLength(0);

    const outcome = await svc1.finishJob(makeFinish(prepared));
    expect(outcome.kind).toBe("accepted");
    await expect.poll(() => deliveredHandoffs).toBe(1);
    await svc1.releaseCoreWork({
      invocationId: "work_durable_1",
      generation: "gen_hooks_cutover",
      preparedDigest: prepared.preparedDigest,
    });
    await svc1.close();

    // Restart cleanly after owner release and process another job.
    const svc2 = new ProcessingService({
      db: f.db,
      ownershipUrl: f.ownershipUrl,
      definitions: [f.definition],
    });
    services.push(svc2);
    await svc2.start();
    const prepared2 = await svc2.prepareJob(makeRequest("work_durable_2"));
    expect(prepared2.resolution.document.data.text).toBe("transformed:1");
    await svc2.close();
  });

  it("rejects symlinked ownership file aliasing state DB without creating gateway_processing_owner there", async () => {
    const f = await createFixture();
    const alias = join(f.dir, "state-alias.db");
    symlinkSync(join(f.dir, "state.db"), alias);
    const svc = new ProcessingService({
      db: f.db,
      ownershipUrl: `file:${alias}`,
      definitions: [f.definition],
    });
    services.push(svc);
    await expect(svc.start()).rejects.toMatchObject({ code: "invalid_request" });
    expect(
      (await f.db.execute("SELECT name FROM sqlite_master WHERE name = 'gateway_processing_owner'")).rows,
    ).toHaveLength(0);
  });

  it("enforces gateway_cutover_generation_fence and gateway_cutover_unresolved_effects across restart and rollback", async () => {
    const f = await createFixture();

    const fenceClient = createClient({ url: f.ownershipUrl });
    try {
      await fenceClient.execute(`
        CREATE TABLE IF NOT EXISTS gateway_cutover_generation_fence (
          singleton INTEGER PRIMARY KEY CHECK(singleton = 1),
          phase TEXT NOT NULL
        )
      `);
      await fenceClient.execute(`
        INSERT INTO gateway_cutover_generation_fence (singleton, phase)
        VALUES (1, 'cutover_complete')
        ON CONFLICT(singleton) DO UPDATE SET phase = excluded.phase
      `);
    } finally {
      fenceClient.close();
    }

    const blocked = new ProcessingService({
      db: f.db,
      ownershipUrl: f.ownershipUrl,
      definitions: [f.definition],
    });
    services.push(blocked);
    await expect(blocked.start()).rejects.toMatchObject({ code: "unavailable" });

    // Unresolved cutover effects MUST still block restart even when phase = 'rolled_back'.
    const effectsClient = createClient({ url: f.ownershipUrl });
    try {
      await effectsClient.execute(
        "UPDATE gateway_cutover_generation_fence SET phase = 'rolled_back' WHERE singleton = 1",
      );
      await effectsClient.execute(
        "CREATE TABLE IF NOT EXISTS gateway_cutover_unresolved_effects (id TEXT PRIMARY KEY)",
      );
      await effectsClient.execute(
        "INSERT INTO gateway_cutover_unresolved_effects (id) VALUES ('eff_1')",
      );
    } finally {
      effectsClient.close();
    }

    const blockedByEffects = new ProcessingService({
      db: f.db,
      ownershipUrl: f.ownershipUrl,
      definitions: [f.definition],
    });
    services.push(blockedByEffects);
    await expect(blockedByEffects.start()).rejects.toMatchObject({ code: "unavailable" });

    // Draining unresolved effects with phase = 'rolled_back' permits clean restart.
    const drainClient = createClient({ url: f.ownershipUrl });
    try {
      await drainClient.execute("DELETE FROM gateway_cutover_unresolved_effects");
    } finally {
      drainClient.close();
    }

    const resumed = new ProcessingService({
      db: f.db,
      ownershipUrl: f.ownershipUrl,
      definitions: [f.definition],
    });
    services.push(resumed);
    await resumed.start();
    const prepared = await resumed.prepareJob(makeRequest("work_after_rollback"));
    expect(prepared.invocationId).toBe("work_after_rollback");
    await resumed.close();
  });
});
