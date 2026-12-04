// @vitest-environment node
import { afterEach, describe, expect, it } from "vitest";
import { spawn, type ChildProcess } from "node:child_process";
import { mkdtempSync, mkdirSync, readFileSync, rmSync, unlinkSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { prepareProcessing } from "../hooks/processingAdapter";
import type { ProcessingHandoff, ProcessingOptionalExecutor } from "../hooks/processingTypes";
import { acquireRecordingRoot } from "./config";
import { createRecordingDestination, type RecordingDestinationOptions } from "./destination";

const target = { identity: "pact", generation: "native-v1" };
const gateway = "http://127.0.0.1:4321/gateway";
const directories: string[] = [];
const destinations: ProcessingOptionalExecutor[] = [];
const protocolChild = String.raw`
const fs=require('node:fs'), readline=require('node:readline');
const [log,mode]=process.argv.slice(1);
function event(value){fs.appendFileSync(log,JSON.stringify({pid:process.pid,...value})+'\n');}
event({kind:'start'});
readline.createInterface({input:process.stdin}).on('line',line=>{
 const r=JSON.parse(line);event({kind:'request',request:r});
 const send=(result,error)=>process.stdout.write(JSON.stringify({version:1,request_id:r.request_id,ok:!error,...(error?{error:{code:error,message:'private diagnostic'}}:{result})})+'\n');
 if(r.op==='open'){send(mode==='wrong_open'?{binding:{...r.binding,agentId:'wrong'},destination:r.destination}:{binding:r.binding,destination:r.destination});return;}
 if(r.op==='close'){send({closed:true});setTimeout(()=>process.exit(0),25);return;}
 if(r.op==='process'){
   if(mode==='block')return;
   if(mode==='malformed'){process.stdout.write('not-json\n');return;}
   if(mode.startsWith('error:')){send(null,mode.slice(6));return;}
   send({handoffId:mode==='wrong_id'?'other':r.handoff.handoffId,committed:mode==='wrong_bool'?1:true,...(mode==='receipt'?{receipt:{revision:9007199254740992}}:{})});
 }
});
`;

async function handoff(sessionId = "session", invocationId = "work"): Promise<ProcessingHandoff> {
  const prepared = await prepareProcessing({ protocol: "nexus.processing/v1", requestId: "attempt", invocationId,
    generation: "program-v1", event: "agent.output", binding: { agentId: "agent", runtimeId: "runtime", sessionId },
    document: { kind: "text", data: { text: "original 🦀" } } }, null);
  return { protocol: "nexus.processing.handoff/v1", handoffId: `handoff-${invocationId}`, invocationId,
    generation: prepared.generation, event: prepared.event, binding: prepared.binding,
    preparedDigest: prepared.preparedDigest, prepared, core: { kind: "stored", receipt: { messageId: invocationId } } as ProcessingHandoff["core"],
    destination: target };
}

async function fixture(mode: string | string[] = "ok", options: RecordingDestinationOptions = {}, configuredTarget = target) {
  const directory = mkdtempSync(join(tmpdir(), "pact-destination-")); directories.push(directory);
  const root = join(directory, "recordings"); mkdirSync(root, { mode: 0o700 });
  const log = join(directory, "requests.jsonl"); const children: ChildProcess[] = []; const closed = new Set<number>();
  let live = 0; let peak = 0;
  const launch: typeof spawn = ((_command: string, args: string[], spawnOptions: object) => {
    expect(args.slice(0, 3)).toEqual(["-I", "-m", "nexus_pact_recorder.pipeline_service"]);
    expect(args).not.toContain("--read-only");
    const behavior = Array.isArray(mode) ? mode[Math.min(children.length, mode.length - 1)]! : mode;
    const child = spawn(process.execPath, ["-e", protocolChild, log, behavior], spawnOptions);
    children.push(child); peak = Math.max(peak, ++live);
    child.once("close", () => { live--; closed.add(child.pid!); });
    return child;
  }) as typeof spawn;
  const config = { root, python: "/usr/bin/python3", gatewayUrl: gateway, tokenFile: join(directory, "MUST_NOT_READ") };
  const executor = await createRecordingDestination(config, configuredTarget,
    { ...options, worker: { requestMs: 1000, closeMs: 100, ...options.worker, spawn: launch } });
  destinations.push(executor);
  const events = () => { try { return readFileSync(log, "utf8").trim().split("\n").filter(Boolean).map(line => JSON.parse(line)); } catch { return []; } };
  return { executor, config, children, closed, events, peak: () => peak, live: () => live };
}
const execute = (executor: ProcessingOptionalExecutor, payload: ProcessingHandoff, signal = new AbortController().signal) =>
  executor.execute(payload, { signal });
afterEach(async () => {
  await Promise.all(destinations.splice(0).map(destination => destination.close()));
  directories.splice(0).forEach(directory => rmSync(directory, { recursive: true, force: true }));
});

describe("bounded direct PACT optional destination", () => {
  it("binds an owned private child without tokens and sends the exact handoff", async () => {
    const f = await fixture(); const payload = await handoff();
    await execute(f.executor, payload);
    expect(f.events().filter(row => row.kind === "request").map(row => row.request)).toEqual([
      { version: 1, request_id: "1", op: "open", binding: { gateway, agentId: "agent", sessionId: "session" }, destination: target },
      { version: 1, request_id: "2", op: "process", handoff: payload },
    ]);
    await f.executor.close(); expect(f.live()).toBe(0);
    const release = await acquireRecordingRoot(f.config.root, gateway, f.config.python); await release();
    await expect(execute(f.executor, payload)).rejects.toMatchObject({ code: "unavailable" });
  });
  it.each(["wrong_id", "wrong_bool", "receipt", "malformed", "wrong_open"])("refuses %s protocol success permanently and joins the child", async mode => {
    const f = await fixture(mode);
    await expect(execute(f.executor, await handoff())).rejects.toMatchObject({ retryable: false });
    expect(f.live()).toBe(0);
  });
  it("evicts and joins idle children at capacity so new targets remain available", async () => {
    const f = await fixture("ok", { maxChildren: 1 });
    await execute(f.executor, await handoff("first", "one"));
    await execute(f.executor, await handoff("second", "two"));
    expect(f.children).toHaveLength(2); expect(f.closed.has(f.children[0]!.pid!)).toBe(true);
    expect(f.peak()).toBe(1);
  });
  it("keeps active targets serialized, rejects capacity, and close joins blocked work before releasing root", async () => {
    const f = await fixture("block", { maxChildren: 1, worker: { requestMs: 60_000 } });
    const first = execute(f.executor, await handoff()).catch(error => error);
    await expect.poll(() => f.events().some(row => row.request?.op === "process")).toBe(true);
    await expect(execute(f.executor, await handoff("session", "conflict"))).rejects.toMatchObject({ code: "backpressure" });
    await expect(execute(f.executor, await handoff("other", "other"))).rejects.toMatchObject({ code: "backpressure" });
    await f.executor.close(); expect(await first).toMatchObject({ code: "unavailable" }); expect(f.live()).toBe(0);
    const release = await acquireRecordingRoot(f.config.root, gateway, f.config.python); await release();
  });
  it("aborts a started request by joining its child before retrying identical payload", async () => {
    const f = await fixture(["block", "ok"], { maxChildren: 1, worker: { requestMs: 60_000 } });
    const controller = new AbortController(); const payload = await handoff();
    const pending = execute(f.executor, payload, controller.signal).catch(error => error);
    await expect.poll(() => f.events().some(row => row.request?.op === "process")).toBe(true);
    controller.abort(); expect(await pending).toMatchObject({ code: "unavailable" }); expect(f.live()).toBe(0);
    await execute(f.executor, payload); expect(f.peak()).toBe(1);
    expect(f.events().filter(row => row.request?.op === "process").map(row => row.request.handoff)).toEqual([payload, payload]);
  });
  it.each(["native_outcome_unknown", "storage_failure", "native_rejected_io", "native_resource_unavailable", "recording_locked"])("joins %s uncertainty and permits service-owned identical retry", async code => {
    const f = await fixture([`error:${code}`, "ok"], { maxChildren: 1 }); const payload = await handoff();
    await expect(execute(f.executor, payload)).rejects.toMatchObject({ code: "unavailable", retryable: true });
    expect(f.live()).toBe(0); await execute(f.executor, payload); expect(f.peak()).toBe(1);
    expect(f.events().filter(row => row.request?.op === "process").map(row => row.request.handoff)).toEqual([payload, payload]);
  });
  it.each(["authentication_denied", "invalid_request", "native_unavailable", "native_corrupt_state", "idempotency_conflict", "unknown_failure"])("does not retry terminal %s", async code => {
    const f = await fixture(`error:${code}`);
    await expect(execute(f.executor, await handoff())).rejects.toMatchObject({ retryable: false });
    expect(f.children).toHaveLength(1); expect(f.live()).toBe(0);
  });
  it("fences admission and joins active children when the lifetime root owner is lost", async () => {
    const f = await fixture("block", { worker: { requestMs: 60_000 } }); const payload = await handoff();
    const pending = execute(f.executor, payload).catch(error => error);
    await expect.poll(() => f.events().some(row => row.request?.op === "process")).toBe(true);
    unlinkSync(join(f.config.root, ".gateway-owner.sqlite3"));
    expect(await pending).toMatchObject({ code: "unavailable" }); expect(f.live()).toBe(0);
    await expect(execute(f.executor, payload)).rejects.toMatchObject({ code: "unavailable" });
  });
  it("rejects altered destination, prepared binding, and payload digest before spawning", async () => {
    const f = await fixture();
    const wrongTarget = await handoff(); wrongTarget.destination = { ...target, generation: "other" };
    await expect(execute(f.executor, wrongTarget)).rejects.toMatchObject({ code: "identity_mismatch", retryable: false });
    const wrongBinding = await handoff(); wrongBinding.binding = { ...wrongBinding.binding, sessionId: "other" };
    await expect(execute(f.executor, wrongBinding)).rejects.toMatchObject({ code: "identity_mismatch", retryable: false });
    const wrongDigest = await handoff(); wrongDigest.preparedDigest = "0".repeat(64);
    await expect(execute(f.executor, wrongDigest)).rejects.toMatchObject({ code: "integrity_failure", retryable: false });
    expect(f.children).toHaveLength(0);
  });
  it("does not spawn for already-aborted work", async () => {
    const f = await fixture(); const controller = new AbortController(); controller.abort();
    await expect(execute(f.executor, await handoff(), controller.signal)).rejects.toMatchObject({ code: "unavailable" });
    expect(f.children).toHaveLength(0);
  });
  it("rejects malformed gateway configuration before acquiring ownership", async () => {
    await expect(createRecordingDestination({ python: "/usr/bin/python3", root: "/not-accessed", gatewayUrl: "http:example.com" }, target))
      .rejects.toMatchObject({ code: "invalid_request" });
  });
  it.each(["\u0080", "\ud800"])("rejects nonportable configured Gateway token %s before ownership", async value => {
    await expect(createRecordingDestination({ python: "/usr/bin/python3", root: "/not-accessed",
      gatewayUrl: `http://127.0.0.1:4000/path${value}` }, target)).rejects.toMatchObject({ code: "invalid_request" });
  });
  it.each((["identity", "generation"] as const).flatMap(field =>
    ["\u0080", "\u009f", "\ud800", "\udfff", "prefix\ud800suffix", "\udc00\ud800"].map(value => ({ field, value }))))(
    "rejects nonportable destination $field token $value before filesystem access", async ({ field, value }) => {
      const directory = mkdtempSync(join(tmpdir(), "pact-destination-invalid-token-")); directories.push(directory);
      // A missing root makes filesystem access observable as ENOENT instead of the
      // required configuration refusal. No fence or child should be consulted.
      await expect(createRecordingDestination({ python: "/usr/bin/python3", root: join(directory, "missing-root"), gatewayUrl: gateway },
        { ...target, [field]: value })).rejects.toMatchObject({ code: "invalid_request", retryable: false });
    });
  it("preserves valid Unicode surrogate pairs in destination identity and generation", async () => {
    const unicodeTarget = { identity: "pact-🦀-你好", generation: "native-🪷-v1" };
    const f = await fixture("ok", {}, unicodeTarget);
    const payload = await handoff(); payload.destination = unicodeTarget;
    await execute(f.executor, payload);
    expect(f.executor.destination).toEqual(unicodeTarget);
    expect(f.events().find(row => row.request?.op === "open").request.destination).toEqual(unicodeTarget);
    expect(f.events().find(row => row.request?.op === "process").request.handoff.destination).toEqual(unicodeTarget);
  });
  it("reuses a healthy lane while preserving invocation-specific immutable snapshots", async () => {
    const f = await fixture(); const payload = await handoff(); const original = structuredClone(payload);
    const first = execute(f.executor, payload);
    payload.binding.sessionId = "mutated"; payload.prepared.originalDocument.data.text = "mutated";
    await first;
    await execute(f.executor, await handoff("session", "second"));
    expect(f.children).toHaveLength(1);
    expect(f.events().filter(row => row.request?.op === "process")[0].request.handoff).toEqual(original);
    expect(f.events().filter(row => row.request?.op === "open")).toHaveLength(1);
  });
  it("bounds eight simultaneous writer children by default and never spawns a ninth", async () => {
    const f = await fixture("block", { worker: { requestMs: 60_000 } });
    const payloads = await Promise.all(Array.from({ length: 9 }, (_, index) => handoff(`session-${index}`, `work-${index}`)));
    const pending = payloads.slice(0, 8).map(payload => execute(f.executor, payload).catch(error => error));
    await expect.poll(() => f.events().filter(row => row.request?.op === "process").length).toBe(8);
    await expect(execute(f.executor, payloads[8]!)).rejects.toMatchObject({ code: "backpressure" });
    expect(f.peak()).toBe(8); await f.executor.close();
    expect(f.live()).toBe(0); expect(await Promise.all(pending)).toHaveLength(8);
  });
  it("joins a timed-out child before allowing the identical handoff to retry", async () => {
    const f = await fixture(["block", "ok"], { maxChildren: 1, worker: { requestMs: 150 } }); const payload = await handoff();
    await expect(execute(f.executor, payload)).rejects.toMatchObject({ code: "unavailable", retryable: true });
    expect(f.live()).toBe(0); await execute(f.executor, payload); expect(f.peak()).toBe(1);
  });
  it("keeps the private 8 MiB frame ceiling a terminal refusal, not an availability retry", async () => {
    const f = await fixture();
    const prepared = await prepareProcessing({ protocol: "nexus.processing/v1", requestId: "attempt", invocationId: "large",
      generation: "program-v1", event: "agent.output", binding: { agentId: "agent", runtimeId: "runtime", sessionId: "session" },
      document: { kind: "text", data: { text: "x".repeat(4 * 1024 * 1024) } } }, null);
    const payload = { ...await handoff(), invocationId: prepared.invocationId, prepared, preparedDigest: prepared.preparedDigest };
    await expect(execute(f.executor, payload)).rejects.toMatchObject({ code: "invalid_request", retryable: false });
    expect(f.live()).toBe(0); expect(f.events().filter(row => row.request?.op === "process")).toHaveLength(0);
  });
});
