// @vitest-environment node
import { existsSync, mkdtempSync, readFileSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { createServer } from "node:net";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { createClient, type Client, type TransactionMode } from "@libsql/client";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { migrateGatewayStore } from "../store/migrations";
import { applyDurableHooksTestSchema } from "./test-fixtures/durableHooksSchema";
import { collectClosedSqliteHandles } from "../../../test-fixtures/closedSqliteHandles";
import { ProcessingService } from "./processingService";
import type { ProcessingDefinition, ProcessingHandoff, ProcessingOptionalExecutor } from "./processingTypes";
import { ProcessingAdapterError } from "./processingAdapter";
import { PersistentProcessRunner } from "./persistentProcessRunner";
import { installedProcessingPython, processingRepository } from "./processingFixture";

let python: ReturnType<typeof installedProcessingPython>;
beforeAll(() => { python = installedProcessingPython(); }, 20_000);
afterAll(() => python?.close());

const directories: string[] = []; const clients: Client[] = []; const services: ProcessingService[] = [];
export function request(id = "work_1", lane = "s"): any {
  return { protocol: "nexus.processing/v1", requestId: "attempt_1", invocationId: id,
    generation: "program_sha256_fixture", event: "agent.output", binding: { agentId: "a", runtimeId: "r", sessionId: lane },
    document: { kind: "text", data: { text: "🦀" } } };
}
function finish(prepared: any): any {
  return { protocol: prepared.protocol, requestId: "finish_1", invocationId: prepared.invocationId,
    generation: prepared.generation, binding: prepared.binding, preparedDigest: prepared.preparedDigest,
    core: { kind: "stored", receipt: { messageId: prepared.invocationId, committed: true } } };
}
export function latch() { let release!: () => void; const promise = new Promise<void>(resolve => { release = resolve; }); return { promise, release }; }
async function fixture(extra: any = {}) {
  const directory = mkdtempSync(join(tmpdir(), "processing-service-")); directories.push(directory);
  const url = `file:${join(directory, "state.db")}`; const ownershipUrl = `file:${join(directory, "owner.db")}`;
  const db = createClient({ url }); clients.push(db); await migrateGatewayStore(db); await applyDurableHooksTestSchema(db);
  const worker = join(directory, "worker.cjs");
  writeFileSync(worker, `let n=0;require('node:readline').createInterface({input:process.stdin}).on('line',line=>{const r=JSON.parse(line); const {protocol,requestId,invocationId,generation}=r;r.document.data.text='transformed:'+ ++n;process.stdout.write(JSON.stringify({protocol,requestId,invocationId,generation,result:{action:'replace',document:r.document}})+'\\n');});`);
  const definition: ProcessingDefinition = { generation: request().generation, events: ["agent.output"],
    transform: { command: [process.execPath, worker], generation: request().generation } };
  const service = new ProcessingService({ db, ownershipUrl, definitions: [definition], ...extra }); services.push(service);
  return { directory, db, url, ownershipUrl, definition, service };
}
afterEach(async () => {
  await Promise.all(services.splice(0).map(service => service.close())); clients.splice(0).forEach(db => db.close());
  await collectClosedSqliteHandles(); directories.splice(0).forEach(path => rmSync(path, { recursive: true, force: true }));
});
describe("runnable durable local processing service", () => {
  it("does not lose accepted optional work admitted while the side pump was reading an empty queue", async () => {
    const f = await fixture(); await f.service.close(); const target = { identity: "recorder", generation: "v1" }; f.definition.optional = target;
    const completed = latch(); const service = new ProcessingService({ db: f.db, ownershipUrl: f.ownershipUrl, definitions: [f.definition], optionalExecutors: [{
      destination: target, execute: async () => completed.release(), close: async () => {} }] }); services.push(service);
    const gate = latch(); const entered = latch(); const list = service.store.listHandoffs.bind(service.store); let calls = 0;
    service.store.listHandoffs = async () => { const rows = await list(); if (++calls === 2) { entered.release(); await gate.promise; } return rows; };
    await service.start(); await entered.promise; const prepared = await service.prepareJob(request());
    expect((await service.finishJob(finish(prepared))).kind).toBe("accepted"); gate.release();
    const result = await Promise.race([completed.promise.then(() => "completed"), new Promise(resolve => setTimeout(() => resolve("hung"), 50))]);
    expect(result).toBe("completed");
  });
  it("does not lose a wake for newly admitted identity work while an earlier pump is publishing", async () => {
    const f = await fixture(); await f.service.close(); delete f.definition.transform; f.definition.optional = { identity: "absent", generation: "v1" };
    const service = new ProcessingService({ db: f.db, ownershipUrl: f.ownershipUrl, definitions: [f.definition] }); services.push(service); await service.start();
    const gate = latch(); const entered = latch(); const save = service.store.savePrepared.bind(service.store); let held = false;
    service.store.savePrepared = async (...args) => { await save(...args); if (!held) { held = true; entered.release(); await gate.promise; } };
    const first = service.prepareJob(request("first")); await entered.promise;
    const second = service.prepareJob(request("second", "other")); await expect.poll(async () => (await service.status()).jobs.length).toBe(2);
    gate.release(); await first;
    const result = await Promise.race([second.then(() => "prepared", e => e.code), new Promise(resolve => setTimeout(() => resolve("hung"), 50))]);
    await service.close(); await second.catch(() => {}); expect(result).toBe("prepared");
  });
  it("joins an in-progress finish transaction before surrendering lifetime ownership", async () => {
    const f = await fixture(); await f.service.start(); const prepared = await f.service.prepareJob(request());
    const gate = latch(); const entered = latch(); const transaction = f.db.transaction.bind(f.db); let hold = true;
    f.db.transaction = async (mode?: TransactionMode) => {
      const tx = await transaction(mode); const execute = tx.execute.bind(tx);
      tx.execute = async statement => {
        const result = await execute(statement);
        const sql = typeof statement === "string" ? statement : statement.sql;
        if (hold && sql.startsWith("SELECT * FROM gateway_processing_jobs")) {
          hold = false; entered.release(); await gate.promise;
        }
        return result;
      };
      return tx;
    };
    const finishing = f.service.finishJob(finish(prepared)); await entered.promise;
    let closed = false; const closing = f.service.close().then(() => { closed = true; });
    await new Promise(resolve => setTimeout(resolve, 30)); const premature = closed;
    gate.release(); await finishing; await closing; expect(premature).toBe(false);
  });
  it("rejects an ownership-file alias of the state DB before creating a lifetime lock there", async () => {
    const f = await fixture(); await f.service.close(); const alias = join(f.directory, "state-alias.db");
    symlinkSync(join(f.directory, "state.db"), alias);
    const service = new ProcessingService({ db: f.db, ownershipUrl: `file:${alias}`, definitions: [f.definition] }); services.push(service);
    await expect(service.start()).rejects.toMatchObject({ code: "invalid_request" });
    expect((await f.db.execute("SELECT name FROM sqlite_master WHERE name='gateway_processing_owner'")).rows).toHaveLength(0);
  });
  it("revokes an aborted queued caller's wait without pretending to erase accepted durable work", async () => {
    const f = await fixture(); await f.service.start(); const first = await f.service.prepareJob(request("first"));
    const abort = new AbortController(); const pending = f.service.prepareJob(request("queued"), { signal: abort.signal });
    await expect.poll(async () => (await f.service.status()).jobs.length).toBe(2);
    abort.abort(); const result = await Promise.race([pending.then(() => "success", e => e.code), new Promise(resolve => setTimeout(() => resolve("hung"), 30))]);
    await f.service.finishJob(finish(first)); await pending.catch(() => {}); expect(result).toBe("unavailable");
  });
  it("aborts and joins a real active child before releasing ownership, retaining owned raw work", async () => {
    const f = await fixture(); const script = join(f.directory, "sleep.py"); const pidFile = join(f.directory, "pid");
    writeFileSync(script, `from egregore.nexus.hooks import output_hook
import pathlib, os, time
@output_hook
def output(event):
    pathlib.Path(${JSON.stringify(pidFile)}).write_text(str(os.getpid()))
    time.sleep(10)
    return event.continue_()
`);
    await f.service.close(); f.definition.transform!.command = [python.executable, "-I", "-m", "egregore.nexus.hooks.runner", "--script", script, "--generation", request().generation];
    const service = new ProcessingService({ db: f.db, ownershipUrl: f.ownershipUrl, definitions: [f.definition] }); services.push(service); await service.start();
    const abort = new AbortController(); const pending = service.prepareJob(request(), { signal: abort.signal });
    const rejected = expect(pending).rejects.toMatchObject({ code: "unavailable" });
    await expect.poll(() => existsSync(pidFile)).toBe(true); const pid = Number(readFileSync(pidFile, "utf8"));
    abort.abort(); await rejected; expect(existsSync(`/proc/${pid}`)).toBe(false);
    await service.close(); expect((await service.store.get("work_1"))?.prepared).toBeUndefined();
    const successor = new ProcessingService({ db: f.db, ownershipUrl: f.ownershipUrl, definitions: [f.definition] }); services.push(successor);
    await successor.start(); await successor.close();
  });
  it("allows a one-slot recording-only definition without consuming a transform worker slot", async () => {
    const f = await fixture(); await f.service.close(); const target = { identity: "recorder", generation: "v1" };
    const service = new ProcessingService({ db: f.db, ownershipUrl: f.ownershipUrl, definitions: [{ generation: request().generation, events: ["agent.output"], optional: target }],
      limits: { workerSlots: 1 }, optionalExecutors: [{ destination: target, execute: async () => {}, close: async () => {} }] });
    services.push(service); await service.start();
    const pending = service.prepareJob(request());
    const result = await Promise.race([pending.then(() => "prepared", e => e.code), new Promise(resolve => setTimeout(() => resolve("hung"), 50))]);
    expect(result).toBe("prepared"); await pending;
  });
  it("restores independently owned pending side work automatically after restart and main release", async () => {
    const entered = latch(); const target = { identity: "recorder", generation: "v1" };
    const down: ProcessingOptionalExecutor = { destination: target, execute: async () => {
      entered.release(); throw new ProcessingAdapterError("unavailable"); }, close: async () => {} };
    const f = await fixture(); f.definition.optional = target; await f.service.close();
    const service = new ProcessingService({ db: f.db, ownershipUrl: f.ownershipUrl, definitions: [f.definition], optionalExecutors: [down] });
    services.push(service); await service.start(); const prepared = await service.prepareJob(request());
    const outcome = await service.finishJob(finish(prepared)); await entered.promise;
    await service.releaseCoreWork({ invocationId: prepared.invocationId, generation: prepared.generation, preparedDigest: prepared.preparedDigest });
    await service.close(); f.db.close(); let calls = 0;
    const reopened = createClient({ url: f.url }); clients.push(reopened);
    const next = new ProcessingService({ db: reopened, ownershipUrl: f.ownershipUrl, definitions: [f.definition],
      optionalExecutors: [{ destination: target, execute: async payload => { calls++; expect(payload.handoffId).toBe((outcome as any).handoffId); }, close: async () => {} }] });
    services.push(next); await next.start(); await expect.poll(async () => (await next.status()).handoffs[0]?.state).toBe("completed");
    expect(calls).toBe(1); expect((await next.status()).jobs).toHaveLength(0);
    await next.releaseHandoff((outcome as any).handoffId); expect((await next.status()).handoffs).toHaveLength(0);
  });
  it("does not let full or unknown-error optional work hold unrelated main processing", async () => {
    const target = { identity: "recorder", generation: "v1" }; const f = await fixture(); f.definition.optional = target; await f.service.close();
    const service = new ProcessingService({ db: f.db, ownershipUrl: f.ownershipUrl, definitions: [f.definition], limits: { optionalItems: 1 },
      optionalExecutors: [{ destination: target, execute: async () => { throw new Error("private diagnostic MUST NOT LEAK"); }, close: async () => {} }] });
    services.push(service); await service.start(); const first = await service.prepareJob(request("first"));
    expect((await service.finishJob(finish(first))).kind).toBe("accepted");
    await expect.poll(async () => (await service.status()).handoffs[0]?.state).toBe("terminal");
    const status = await service.status(); expect(status.handoffs[0]?.error).toBe("invalid_result"); expect(JSON.stringify(status)).not.toContain("MUST NOT LEAK");
    const next = await service.prepareJob(request("next", "unrelated"));
    const finishNext = finish(next); expect(await service.finishJob(finishNext)).toEqual({ kind: "not_admitted", reason: "capacity" });
    await service.releaseHandoff(status.handoffs[0]!.payload.handoffId);
    expect(await service.finishJob({ ...finishNext, requestId: "retry_after_freeing_capacity" })).toEqual({ kind: "not_admitted", reason: "capacity" });
    expect((await service.status()).handoffs).toHaveLength(0);
  });
  it("keeps admitted optional work ordered on its own lane independently of finished Core work", async () => {
    const target = { identity: "recorder", generation: "v1" }; const blocked = latch(); const entered = latch(); const order: string[] = [];
    const f = await fixture(); f.definition.optional = target; await f.service.close();
    const service = new ProcessingService({ db: f.db, ownershipUrl: f.ownershipUrl, definitions: [f.definition], optionalExecutors: [{ destination: target,
      execute: async payload => { order.push(payload.invocationId); if (order.length === 1) { entered.release(); await blocked.promise; } }, close: async () => {} }] });
    services.push(service); await service.start(); const first = await service.prepareJob(request("first")); await service.finishJob(finish(first)); await entered.promise;
    const second = await service.prepareJob(request("second")); await service.finishJob(finish(second)); expect(order).toEqual(["first"]);
    blocked.release(); await expect.poll(() => order).toEqual(["first", "second"]);
  });
  it("recording-only preparation is identity even when the optional executor is unavailable", async () => {
    const f = await fixture(); await f.service.close(); delete f.definition.transform; f.definition.optional = { identity: "absent", generation: "v1" };
    const service = new ProcessingService({ db: f.db, ownershipUrl: f.ownershipUrl, definitions: [f.definition] }); services.push(service); await service.start();
    const prepared = await service.prepareJob(request()); expect(prepared.handlerApplied).toBe(false);
    expect(prepared.resolution.document).toEqual(request().document); expect((await service.status()).workers).toBe(0);
    expect(await service.finishJob(finish(prepared))).toEqual({ kind: "not_admitted", reason: "configuration_unavailable" });
  });
  it("validates malformed generation command/environment and refuses to use state DB as owner lock", async () => {
    const f = await fixture(); await f.service.close();
    for (const bad of [{ ...f.definition, transform: { ...f.definition.transform, command: ["relative-python"] } },
      { ...f.definition, transform: { ...f.definition.transform, generation: "wrong" } },
      { ...f.definition, events: ["unknown"] }, { ...f.definition, transform: { ...f.definition.transform, env: { CREDENTIAL: 3 } } }]) {
      expect(() => new ProcessingService({ db: f.db, ownershipUrl: f.ownershipUrl, definitions: [bad as any] })).toThrow(ProcessingAdapterError);
    }
    const service = new ProcessingService({ db: f.db, ownershipUrl: f.url, definitions: [f.definition] }); services.push(service);
    await expect(service.start()).rejects.toMatchObject({ code: "invalid_request" });
  });
  it("reuses nondeterministic installed Python preparation after SQLite close/reopen without SDK subscribers/dependencies", async () => {
    const f = await fixture(); const script = join(f.directory, "hook.py"); const counter = join(f.directory, "counter");
    writeFileSync(script, `from egregore.nexus.hooks import output_hook
import sys, pathlib, uuid, importlib.util
assert 'egregore.nexus.reader' not in sys.modules
assert importlib.util.find_spec('httpx') is None
assert importlib.util.find_spec('pact') is None
@output_hook
def output(event):
    path = pathlib.Path(${JSON.stringify(counter)})
    count = int(path.read_text()) + 1 if path.exists() else 1
    path.write_text(str(count))
    return event.replace_text(f'{count}:{uuid.uuid4()}')
`);
    f.definition.transform!.command = [python.executable, "-I", "-m", "egregore.nexus.hooks.runner", "--script", script, "--generation", request().generation];
    await f.service.close(); const service = new ProcessingService({ db: f.db, ownershipUrl: f.ownershipUrl, definitions: [f.definition] });
    services.push(service); await service.start(); const prepared = await service.prepareJob(request());
    expect(readFileSync(counter, "utf8")).toBe("1"); await service.close(); f.db.close();
    const reopened = createClient({ url: f.url }); clients.push(reopened); await migrateGatewayStore(reopened); await applyDurableHooksTestSchema(reopened);
    const next = new ProcessingService({ db: reopened, ownershipUrl: f.ownershipUrl, definitions: [f.definition] }); services.push(next); await next.start();
    expect(await next.prepareJob({ ...request(), requestId: "new_attempt" })).toEqual(prepared);
    expect(readFileSync(counter, "utf8")).toBe("1"); expect((await next.status()).workers).toBe(0);
    await next.finishJob(finish(prepared)); const another = await next.prepareJob(request("distinct_work"));
    expect(another.resolution.document.data.text).not.toBe(prepared.resolution.document.data.text); expect(readFileSync(counter, "utf8")).toBe("2");
  });
  it("a real Python callback latch leaves Core writer untouched until the persisted transformation returns", async () => {
    const f = await fixture(); const server = createServer(socket => socket.on("error", () => {})); server.listen(0, "127.0.0.1"); await once(server, "listening");
    const address = server.address() as { port: number }; const connection = once(server, "connection");
    const script = join(f.directory, "latch.py");
    writeFileSync(script, `from egregore.nexus.hooks import output_hook
import socket
@output_hook
def output(event):
    with socket.create_connection(('127.0.0.1', ${address.port})) as latch:
        latch.recv(1)
    return event.replace_text('transformed before Core')
`);
    f.definition.transform!.command = [python.executable, "-I", "-m", "egregore.nexus.hooks.runner", "--script", script, "--generation", request().generation];
    await f.service.close(); const service = new ProcessingService({ db: f.db, ownershipUrl: f.ownershipUrl, definitions: [f.definition] }); services.push(service); await service.start();
    let writes = 0; const pending = service.prepareJob(request()).then(async prepared => {
      writes++; expect(prepared.resolution.document.data.text).toBe("transformed before Core"); await service.finishJob(finish(prepared));
    });
    const [socket] = await connection; expect(writes).toBe(0); socket.write("go"); await pending; expect(writes).toBe(1);
    socket.destroy(); await new Promise<void>(resolve => server.close(() => resolve()));
  });
  it("actual service death releases SQLite owner exclusion, while witnessing the detached-worker parent-loss limitation", async () => {
    const f = await fixture(); await f.service.close(); const script = join(f.directory, "blocked.py");
    const server = createServer(socket => socket.on("error", () => {})); server.listen(0, "127.0.0.1"); await once(server, "listening");
    const address = server.address() as { port: number }; const connection = once(server, "connection");
    const pidFile = join(f.directory, "child.pid");
    writeFileSync(script, `from egregore.nexus.hooks import output_hook
import socket, pathlib, os
@output_hook
def output(event):
    pathlib.Path(${JSON.stringify(pidFile)}).write_text(str(os.getpid()))
    with socket.create_connection(('127.0.0.1', ${address.port})) as latch:
        latch.recv(1)
    return event.continue_()
`);
    f.definition.transform!.command = [python.executable, "-I", "-m", "egregore.nexus.hooks.runner", "--script", script, "--generation", request().generation];
    const entry = join(f.directory, "owner.mts");
    writeFileSync(entry, `import {createRequire} from 'node:module';
const require=createRequire(${JSON.stringify(join(processingRepository, "gateway/package.json"))});
const {createClient}=require('@libsql/client');
import {ProcessingService} from ${JSON.stringify(join(processingRepository, "gateway/src/server/hooks/processingService.ts"))};
const db=createClient({url:${JSON.stringify(f.url)}});
const service=new ProcessingService({db,ownershipUrl:${JSON.stringify(f.ownershipUrl)},definitions:${JSON.stringify([f.definition])}});
await service.start(); await service.prepareJob(${JSON.stringify(request())});
`);
    const owner = spawn(process.execPath, ["--import", join(processingRepository, "gateway/node_modules/tsx/dist/loader.mjs"), entry],
      { stdio: ["ignore", "pipe", "pipe"] });
    let oldPid = 0; let socket: any;
    try {
      [socket] = await connection; oldPid = Number(readFileSync(pidFile, "utf8"));
      const successor = new ProcessingService({ db: f.db, ownershipUrl: f.ownershipUrl, definitions: [f.definition] }); services.push(successor);
      await expect(successor.start()).rejects.toMatchObject({ code: "unavailable" });
      const exit = once(owner, "exit"); owner.kill("SIGKILL"); await exit;
      expect(existsSync(`/proc/${oldPid}`)).toBe(true); // SQLite owner death is not arbitrary callback death.
      const reconnected = once(server, "connection"); await successor.start();
      const pending = successor.prepareJob({ ...request(), requestId: "successor_attempt" });
      const [nextSocket] = await reconnected; nextSocket.write("go"); await pending; nextSocket.destroy();
    } finally {
      owner.kill("SIGKILL"); if (oldPid) { try { process.kill(-oldPid, "SIGKILL"); } catch {} }
      socket?.destroy(); await new Promise<void>(resolve => server.close(() => resolve()));
    }
  }, 20_000);
  it("bounds duplicate pending API waits rather than retaining an unbounded attempt ledger", async () => {
    const gate = latch(); const entered = latch();
    const f = await fixture({ limits: { mainItems: 1, laneItems: 1 }, runnerFactory: () => ({
      invoke: async (r: any) => { entered.release(); await gate.promise; return { protocol: r.protocol, requestId: r.requestId,
        invocationId: r.invocationId, generation: r.generation, result: { action: "continue" } }; },
      close: async () => {}, closed: gate.promise,
    }) });
    await f.service.start(); const first = f.service.prepareJob(request()); await entered.promise;
    const duplicate = f.service.prepareJob(request());
    const result = await Promise.race([duplicate.then(() => "success", e => e.code), new Promise(resolve => setTimeout(() => resolve("unbounded_wait"), 30))]);
    gate.release(); await first; await duplicate.catch(() => {}); expect(result).toBe("backpressure");
  });
  it("rejects pending caller promises if attempt persistence fails instead of hanging", async () => {
    const f = await fixture(); await f.service.start();
    await f.db.execute("CREATE TRIGGER ignore_attempt BEFORE UPDATE ON gateway_processing_jobs BEGIN SELECT RAISE(IGNORE); END");
    const pending = f.service.prepareJob(request());
    const result = await Promise.race([pending.then(() => "success", e => e.code), new Promise(resolve => setTimeout(() => resolve("hung"), 100))]);
    await f.db.execute("DROP TRIGGER ignore_attempt"); expect(result).toBe("integrity_failure");
  });
  it("automatically replaces a joined crashed child without publishing its stale attempt", async () => {
    const f = await fixture(); const marker = join(f.directory, "once");
    writeFileSync(f.definition.transform!.command[1]!, `const fs=require('node:fs');require('node:readline').createInterface({input:process.stdin}).on('line',line=>{if(!fs.existsSync(${JSON.stringify(marker)})){fs.writeFileSync(${JSON.stringify(marker)},'crashed');process.exit(19);}const r=JSON.parse(line);const {protocol,requestId,invocationId,generation}=r;process.stdout.write(JSON.stringify({protocol,requestId,invocationId,generation,result:{action:'continue'}})+'\\n');});`);
    await f.service.start(); await expect(f.service.prepareJob(request())).rejects.toMatchObject({ code: "unavailable" });
    const retried = await f.service.prepareJob({ ...request(), requestId: "retry" });
    expect(retried.resolution.document).toEqual(request().document); expect((await f.service.status()).workers).toBe(1);
  });
  it("returns visible backpressure when more generations than worker slots are requested", async () => {
    const f = await fixture(); await f.service.close();
    const other = structuredClone(f.definition); other.generation = "other"; other.transform!.generation = "other";
    const service = new ProcessingService({ db: f.db, ownershipUrl: f.ownershipUrl, definitions: [f.definition, other], limits: { workerSlots: 1 },
      runnerFactory: options => new PersistentProcessRunner(options) }); services.push(service); await service.start();
    const first = await service.prepareJob(request()); await service.finishJob(finish(first));
    await expect(service.prepareJob({ ...request("second", "other"), generation: "other" })).rejects.toMatchObject({ code: "backpressure" });
    expect((await service.status()).workers).toBe(1);
  });
  it("prepares before Core finish, caches across restart and separates equal bodies by work ID", async () => {
    const f = await fixture(); await f.service.start();
    const prepared = await f.service.prepareJob(request()); expect(prepared.resolution.document.data.text).toBe("transformed:1");
    await f.service.close();
    const next = new ProcessingService({ db: f.db, ownershipUrl: f.ownershipUrl, definitions: [f.definition] }); services.push(next); await next.start();
    expect(await next.prepareJob({ ...request(), requestId: "retry_after_restart" })).toEqual(prepared);
    expect(await next.finishJob(finish(prepared))).toEqual({ kind: "not_configured" });
    const another = await next.prepareJob(request("work_2")); expect(another.invocationId).toBe("work_2");
  });
  it("does not overtake unfinished exact Core lane, while unrelated lanes progress", async () => {
    const { service } = await fixture(); await service.start();
    const first = await service.prepareJob(request("first"));
    let secondDone = false; const second = service.prepareJob(request("second")).then(value => { secondDone = true; return value; });
    await service.prepareJob(request("unrelated", "other")); expect(secondDone).toBe(false);
    await service.finishJob(finish(first)); expect((await second).invocationId).toBe("second");
  });
  it("finishes while direct optional callback is blocked; close retains process ownership until settlement", async () => {
    const blocked = latch(); const entered = latch(); let payload: ProcessingHandoff | undefined;
    const executor: ProcessingOptionalExecutor = { destination: { identity: "recorder", generation: "v1" },
      execute: async value => { payload = value; entered.release(); await blocked.promise; }, close: async () => {} };
    const f = await fixture({ optionalExecutors: [executor] });
    f.definition.optional = executor.destination;
    // Definitions are immutable snapshots, not live mutable configuration.
    await f.service.close(); const service = new ProcessingService({ db: f.db, ownershipUrl: f.ownershipUrl,
      definitions: [f.definition], optionalExecutors: [executor] }); services.push(service); await service.start();
    const prepared = await service.prepareJob(request()); const finished = finish(prepared);
    const outcome = await service.finishJob(finished); expect(outcome.kind).toBe("accepted"); await entered.promise;
    expect(payload?.prepared.originalDocument).toEqual(request().document); expect(payload?.prepared).toEqual(prepared);
    expect(payload?.core).toEqual(finished.core);
    expect(await service.finishJob({ ...finished, requestId: "lost_reply" })).toEqual(outcome);
    let closed = false; const closing = service.close().then(() => { closed = true; });
    await new Promise(resolve => setImmediate(resolve)); expect(closed).toBe(false);
    const successor = new ProcessingService({ db: f.db, ownershipUrl: f.ownershipUrl, definitions: [f.definition] }); services.push(successor);
    await expect(successor.start()).rejects.toMatchObject({ code: "unavailable" });
    blocked.release(); await closing; await successor.start();
  });
  it("rejects before child creation when admission is full or definition/event is unavailable", async () => {
    let workers = 0;
    const f = await fixture({ limits: { mainBytes: 100, laneBytes: 100 }, runnerFactory: () => { workers++; throw new Error("must not run"); } });
    await f.service.start(); await expect(f.service.prepareJob(request())).rejects.toMatchObject({ code: "backpressure" });
    await expect(f.service.prepareJob({ ...request(), generation: "missing" })).rejects.toMatchObject({ code: "unavailable" });
    const input = { ...request(), event: "agent.input", document: { kind: "text", purpose: "prompt", data: { text: "input" } } };
    await expect(f.service.prepareJob(input)).rejects.toMatchObject({ code: "unavailable" }); expect(workers).toBe(0);
  });
  it("has a no-config zero-child zero-ownership-file path", async () => {
    const f = await fixture({ definitions: [] }); await f.service.start();
    await expect(f.service.prepareJob(request())).rejects.toMatchObject({ code: "unavailable" });
    expect(existsSync(join(f.directory, "owner.db"))).toBe(false);
  });
  it("retries transient optional failures indefinitely but marks unknown errors terminal", async () => {
    let calls = 0; const executor: ProcessingOptionalExecutor = { destination: { identity: "recorder", generation: "v1" },
      execute: async () => { if (++calls <= 12) throw new ProcessingAdapterError("unavailable"); }, close: async () => {} };
    const f = await fixture(); f.definition.optional = executor.destination; await f.service.close();
    const service = new ProcessingService({ db: f.db, ownershipUrl: f.ownershipUrl, definitions: [f.definition],
      optionalExecutors: [executor], limits: { retryBaseMs: 1, retryMaxMs: 2 } }); services.push(service); await service.start();
    const prepared = await service.prepareJob(request()); await service.finishJob(finish(prepared));
    await expect.poll(async () => (await service.status()).handoffs[0]?.state, { timeout: 5_000 }).toBe("completed"); expect(calls).toBe(13);
  });
  it("recovers from transient SQLITE_FULL/SQLITE_BUSY in pump/execute with backoff without latching integrity_failure or leaking error details", async () => {
    const f = await fixture(); await f.service.close();
    let clock = 1_700_000_000_000;
    const service = new ProcessingService({
      db: f.db,
      ownershipUrl: f.ownershipUrl,
      definitions: [f.definition],
      now: () => clock,
      retryInitialDelayMs: 10,
      retryMaxDelayMs: 40,
    });
    services.push(service);
    await service.start();

    let remainingFailures = 2;
    const origUpdate = service.store.updateJob.bind(service.store);
    vi.spyOn(service.store, "updateJob").mockImplementation(async (id, patch) => {
      if (remainingFailures > 0) {
        remainingFailures -= 1;
        throw Object.assign(
          new Error(
            "SQLITE_FULL at /home/secret/gateway.db running UPDATE processing_jobs SET body = 'private-message-body'",
          ),
          { code: "SQLITE_FULL" },
        );
      }
      return origUpdate(id, patch);
    });

    // Caller rejects promptly with retryable unavailable (never hangs, never latches integrity_failure).
    await expect(service.prepareJob(request("work_storage"))).rejects.toMatchObject({
      code: "unavailable",
      retryable: true,
    });

    const degraded = service.health();
    expect(degraded).toMatchObject({
      status: "degraded",
      lastError: "sqlite_full",
      since: 1_700_000_000_000,
    });
    expect(degraded.consecutiveFailures).toBeGreaterThanOrEqual(1);
    const serialized = JSON.stringify(degraded);
    expect(serialized).not.toContain("/home/secret/gateway.db");
    expect(serialized).not.toContain("UPDATE processing_jobs");
    expect(serialized).not.toContain("private-message-body");

    // Durable job remains non-terminal and automatically finishes preparation once storage recovers.
    await expect.poll(async () => {
      const jobs = (await service.status()).jobs;
      return jobs.find((job) => job.request.invocationId === "work_storage")?.prepared?.resolution.document.data.text;
    }).toBe("transformed:1");

    expect(service.health()).toMatchObject({
      status: "ok",
      lastError: null,
      since: null,
      consecutiveFailures: 0,
    });
    const prepared = await service.prepareJob({ ...request("work_storage"), requestId: "caller_retry" });
    expect(prepared.resolution.document.data.text).toBe("transformed:1");
  });
  it("cancels active storage retry backoff timer cleanly on close() with zero leaked timers", async () => {
    const f = await fixture(); await f.service.close();
    const service = new ProcessingService({
      db: f.db,
      ownershipUrl: f.ownershipUrl,
      definitions: [f.definition],
      retryInitialDelayMs: 5_000,
      retryMaxDelayMs: 15_000,
    });
    services.push(service);
    await service.start();
    vi.spyOn(service.store, "listJobs").mockRejectedValue(
      Object.assign(new Error("SQLITE_BUSY: database is locked"), { code: "SQLITE_BUSY" }),
    );
    await service.store.admit(request("work_close_timer") as any);
    (service as unknown as { wake(): void }).wake();
    await expect.poll(() => service.health().status).toBe("degraded");
    expect(service.health().lastError).toBe("sqlite_busy");

    const closeStart = Date.now();
    await service.close();
    expect(Date.now() - closeStart).toBeLessThan(1_000);
    expect((service as unknown as { backoffTimer?: unknown }).backoffTimer).toBeUndefined();
  });

  it("enforces gateway_cutover_generation_fence and gateway_cutover_unresolved_effects across restart and rollback", async () => {
    const f = await fixture();
    await f.service.close();

    // Active cutover fence blocks ProcessingService restart.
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

    const blocked = new ProcessingService({ db: f.db, ownershipUrl: f.ownershipUrl, definitions: [f.definition] });
    services.push(blocked);
    await expect(blocked.start()).rejects.toMatchObject({ code: "unavailable" });

    // Unresolved cutover effects ALSO block restart even after fence transitions to rolled_back.
    const effectsClient = createClient({ url: f.ownershipUrl });
    try {
      await effectsClient.execute("UPDATE gateway_cutover_generation_fence SET phase = 'rolled_back' WHERE singleton = 1");
      await effectsClient.execute("CREATE TABLE IF NOT EXISTS gateway_cutover_unresolved_effects (id TEXT PRIMARY KEY)");
      await effectsClient.execute("INSERT INTO gateway_cutover_unresolved_effects (id) VALUES ('eff_1')");
    } finally {
      effectsClient.close();
    }

    const blockedByEffects = new ProcessingService({ db: f.db, ownershipUrl: f.ownershipUrl, definitions: [f.definition] });
    services.push(blockedByEffects);
    await expect(blockedByEffects.start()).rejects.toMatchObject({ code: "unavailable" });

    // Draining unresolved effects with phase = 'rolled_back' permits clean restart.
    const drainClient = createClient({ url: f.ownershipUrl });
    try {
      await drainClient.execute("DELETE FROM gateway_cutover_unresolved_effects");
    } finally {
      drainClient.close();
    }

    const resumed = new ProcessingService({ db: f.db, ownershipUrl: f.ownershipUrl, definitions: [f.definition] });
    services.push(resumed);
    await resumed.start();
    const prepared = await resumed.prepareJob(request("work_after_rollback"));
    expect(prepared.invocationId).toBe("work_after_rollback");
    await resumed.close();
  });
});
