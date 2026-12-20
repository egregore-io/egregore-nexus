import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createClient, type Client } from "@libsql/client";
import { afterEach, describe, expect, it } from "vitest";
import { migrateGatewayStore } from "../store/migrations";
import { applyDurableHooksTestSchema } from "./test-fixtures/durableHooksSchema";
import { prepareProcessing } from "./processingAdapter";
import { ProcessingStore } from "./processingStore";
import { collectClosedSqliteHandles } from "../../../test-fixtures/closedSqliteHandles";

export function request(id = "work_1"): any {
  return { protocol: "nexus.processing/v1", requestId: "attempt_1", invocationId: id,
    generation: "program_sha256_fixture", event: "agent.output",
    binding: { agentId: "a", runtimeId: "r", sessionId: "s" },
    document: { kind: "text", data: { text: "🦀" } } };
}
const directories: string[] = []; const clients: Client[] = [];
async function fixture() {
  const directory = mkdtempSync(join(tmpdir(), "processing-store-")); directories.push(directory);
  const url = `file:${join(directory, "state.db")}`;
  const db = createClient({ url }); clients.push(db); await migrateGatewayStore(db); await applyDurableHooksTestSchema(db);
  return { db, url, store: new ProcessingStore(db) };
}
afterEach(async () => { clients.splice(0).forEach(db => db.close()); await collectClosedSqliteHandles();
  directories.splice(0).forEach(path => rmSync(path, { recursive: true, force: true })); });

describe("durable processing store", () => {
  it("rejects same-size retry/state metadata corruption rather than quietly trusting a false settlement", async () => {
    const { db, store } = await fixture(); const raw = request(); await store.admit(raw);
    const prepared = await prepareProcessing(raw, null); await store.savePrepared(raw.invocationId, prepared);
    await store.finish({ protocol: raw.protocol, requestId: "finish", invocationId: raw.invocationId,
      generation: raw.generation, preparedDigest: prepared.preparedDigest, binding: raw.binding,
      core: { kind: "stored", receipt: { id: "m" } } }, { identity: "recorder", generation: "v1" }, true);
    await db.execute("UPDATE gateway_processing_handoffs SET record_json=replace(record_json,'\"attempts\":0','\"attempts\":9')");
    await expect(store.listHandoffs()).rejects.toMatchObject({ code: "integrity_failure" });
  });
  it("lets the explicit no-further-Core-retry owner retire unfinished preparation and unprepared failure", async () => {
    const { store } = await fixture(); const raw = request(); const row = await store.admit(raw);
    await store.release({ invocationId: raw.invocationId, generation: raw.generation, workDigest: row.workDigest });
    expect(await store.get(raw.invocationId)).toBeUndefined();
    await store.admit(request("prepared")); const prepared = await prepareProcessing(request("prepared"), null);
    await store.savePrepared("prepared", prepared);
    await store.release({ invocationId: "prepared", generation: prepared.generation, preparedDigest: prepared.preparedDigest });
    expect(await store.get("prepared")).toBeUndefined();
  });
  it("rejects an over-budget persisted queue on reopen rather than trusting cached data", async () => {
    const { db, store } = await fixture(); await store.admit(request());
    await store.savePrepared("work_1", await prepareProcessing(request(), null));
    await expect(new ProcessingStore(db, { mainBytes: 100, laneBytes: 100 }).get("work_1"))
      .rejects.toMatchObject({ code: "integrity_failure" });
  });
  it("detects same-size admitted document corruption before it can become a new callback input", async () => {
    const { db, store } = await fixture(); await store.admit(request());
    await db.execute("UPDATE gateway_processing_jobs SET record_json=replace(record_json,'🦀','🦞')");
    await expect(store.get("work_1")).rejects.toMatchObject({ code: "integrity_failure" });
  });
  it("strictly rejects corrupted Core facts, binding, digest and state on persisted reread", async () => {
    for (const change of [(value: any) => { value.prepared.preparedDigest = "0".repeat(64); },
      (value: any) => { value.prepared.binding.sessionId = 1; }, (value: any) => { value.finish.core.receipt.id = "corrupt!"; },
      (value: any) => { value.prepared.handlerApplied = "false"; }, (value: any) => { value.terminal = false; }]) {
      const { db, store } = await fixture(); const raw = request(); await store.admit(raw);
      const prepared = await prepareProcessing(raw, null); await store.savePrepared(raw.invocationId, prepared);
      await store.finish({ protocol: raw.protocol, requestId: "finish", invocationId: raw.invocationId,
        generation: raw.generation, preparedDigest: prepared.preparedDigest, binding: raw.binding,
        core: { kind: "stored", receipt: { id: "original" } } }, undefined, false);
      const row = (await db.execute("SELECT record_json FROM gateway_processing_jobs")).rows[0]!;
      const value = JSON.parse(String(row.record_json)); change(value);
      // Recalculate UTF8 size to ensure validation does not merely rely on byte_count.
      const canonical = (v: any): string => v !== null && typeof v === "object" && !Array.isArray(v)
        ? `{${Object.keys(v).sort().map(k => `${JSON.stringify(k)}:${canonical(v[k])}`).join(",")}}`
        : Array.isArray(v) ? `[${v.map(canonical).join(",")}]` : JSON.stringify(v);
      await db.execute({ sql: "UPDATE gateway_processing_jobs SET record_json=?", args: [canonical(value)] });
      await expect(store.get(raw.invocationId)).rejects.toMatchObject({ code: "integrity_failure" });
    }
  });
  it("atomically owns exact handoff and stable finish fact until explicit reclamation", async () => {
    const { store } = await fixture(); const raw = request(); await store.admit(raw);
    const prepared = await prepareProcessing(raw, null); await store.savePrepared(raw.invocationId, prepared);
    const finish = { protocol: raw.protocol, requestId: "finish", invocationId: raw.invocationId,
      generation: raw.generation, preparedDigest: prepared.preparedDigest, binding: raw.binding,
      core: { kind: "stored", receipt: { messageId: "m", nested: { committed: true } } } };
    const destination = { identity: "recorder", generation: "recorder-v1" };
    const outcome = await store.finish(finish, destination, true);
    expect(outcome.kind).toBe("accepted");
    expect(await store.finish({ ...finish, requestId: "lost-reply-retry" }, destination, true)).toEqual(outcome);
    await expect(store.finish({ ...finish, core: { kind: "stored", receipt: { messageId: "different" } } }, destination, true))
      .rejects.toMatchObject({ code: "identity_mismatch" });
    const side = await store.listHandoffs(); expect(side).toHaveLength(1);
    expect(side[0]?.payload.prepared).toEqual(prepared); expect(side[0]?.payload.core).toEqual(finish.core);
    await store.release({ invocationId: raw.invocationId, generation: raw.generation, preparedDigest: prepared.preparedDigest });
    expect(await store.get(raw.invocationId)).toBeUndefined(); expect(await store.listHandoffs()).toHaveLength(1);
    await expect(store.releaseHandoff(side[0]!.payload.handoffId)).rejects.toMatchObject({ code: "invalid_request" });
    await store.updateHandoff(side[0]!.payload.handoffId, { attempts: 1, nextRetry: 0, state: "completed" });
    await store.releaseHandoff(side[0]!.payload.handoffId); expect(await store.listHandoffs()).toHaveLength(0);
  });
  it("persists not-admitted side capacity and does not consume main budget", async () => {
    const { db } = await fixture(); const store = new ProcessingStore(db, { optionalItems: 1 });
    for (const id of ["one", "two"]) {
      const raw = request(id); await store.admit(raw); const prepared = await prepareProcessing(raw, null);
      await store.savePrepared(id, prepared);
      const finish = { protocol: raw.protocol, requestId: "finish", invocationId: id, generation: raw.generation,
        preparedDigest: prepared.preparedDigest, binding: raw.binding, core: { kind: "stored", receipt: { id } } };
      const outcome = await store.finish(finish, { identity: "recorder", generation: "v1" }, true);
      expect(outcome.kind).toBe(id === "one" ? "accepted" : "not_admitted");
      if (id === "two") expect(await store.finish(finish, undefined, false)).toEqual(outcome);
    }
    expect((await store.admit(request("unrelated"))).request.invocationId).toBe("unrelated");
  });
  it("persists an exact preparation across file SQLite reopen and ignores only requestId", async () => {
    const { db, url, store } = await fixture(); const raw = request();
    await store.admit(raw); const prepared = await prepareProcessing(raw, null);
    await store.savePrepared(raw.invocationId, prepared); db.close();
    const reopened = createClient({ url }); clients.push(reopened);
    const retry = { ...raw, requestId: "retry" };
    expect((await new ProcessingStore(reopened).admit(retry)).prepared).toEqual(prepared);
  });
  it("rejects same-ID routing/content/generation conflicts and corrupt persisted booleans", async () => {
    const { db, store } = await fixture(); const raw = request(); await store.admit(raw);
    for (const changed of [{ ...raw, generation: "other" }, { ...raw, binding: { ...raw.binding, sessionId: "other" } },
      { ...raw, document: { kind: "text", data: { text: "other" } } }]) {
      await expect(store.admit(changed)).rejects.toMatchObject({ code: "identity_mismatch" });
    }
    await store.savePrepared(raw.invocationId, await prepareProcessing(raw, null));
    await db.execute("UPDATE gateway_processing_jobs SET record_json=replace(record_json,'\"handlerApplied\":false','\"handlerApplied\":0')");
    await expect(store.get(raw.invocationId)).rejects.toMatchObject({ code: "integrity_failure" });
  });
  it("rejects UTF8 admission before executing and retains raw work after result budget rollback", async () => {
    const { db } = await fixture(); const store = new ProcessingStore(db, { mainBytes: 1200, laneBytes: 1200 });
    const raw = request(); await store.admit(raw);
    const prepared = await prepareProcessing(raw, async req => ({ protocol: req.protocol, requestId: req.requestId,
      invocationId: req.invocationId, generation: req.generation,
      result: { action: "replace", document: { ...req.document, data: { text: "🦀".repeat(200) } } } }));
    await expect(store.savePrepared(raw.invocationId, prepared)).rejects.toMatchObject({ code: "backpressure" });
    expect((await store.get(raw.invocationId))?.prepared).toBeUndefined();
    await expect(store.admit({ ...request("other"), document: { kind: "text", data: { text: "🦀".repeat(300) } } }))
      .rejects.toMatchObject({ code: "backpressure" });
  });
});
