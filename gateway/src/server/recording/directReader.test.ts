// @vitest-environment node
import { afterEach, describe, expect, it, vi } from "vitest";
import { spawn, type ChildProcess } from "node:child_process";
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createDirectRecordingReader, type DirectRecordingReader, type DirectRecordingReaderOptions, type RecordingServiceHealth } from "./directReader";

const gateway = "http://127.0.0.1:4321/gateway";
const binding = { gateway, agentId: "agent", sessionId: "session" };
const destination = { identity: "pact", generation: "native-v1" };
const query = { cursor: null, direction: "before", limit: 80 } as const;
const directories: string[] = [];
const readers: DirectRecordingReader[] = [];
const protocolChild = String.raw`
const fs=require('node:fs'), readline=require('node:readline');
const [log,mode]=process.argv.slice(1);
readline.createInterface({input:process.stdin}).on('line',line=>{
 const r=JSON.parse(line);fs.appendFileSync(log,JSON.stringify(r)+'\n');
 if(mode==='block')return;
 if(mode==='malformed'){process.stdout.write('invalid\n');return;}
 if(mode==='failure'){process.stdout.write(JSON.stringify({version:1,request_id:r.request_id,ok:false,error:{code:'invalid_cursor',message:'PRIVATE'}})+'\n');return;}
 const result={version:1,binding:r.binding,recordingId:'direct',nativeVersion:null,records:[],before:null,after:null,has_before:false,has_after:false};
 if(mode==='foreign')result.binding={...r.binding,sessionId:'other'};
 if(mode==='version')result.version=true;
 if(mode==='extra')result.unexpected=true;
 if(mode==='records')result.records={};
 if(mode==='too_many')result.records=Array.from({length:r.query.limit+1},()=>({}));
 if(mode==='flags')result.has_before=1;
 if(mode==='cursor')result.after='';
 if(mode==='native')result.nativeVersion={fileIdentity:'file',branchId:'foreign',revision:1};
 if(mode==='page')Object.assign(result,{nativeVersion:{fileIdentity:'file',branchId:'main',revision:7},records:[{revision:7,ordinal:2,branch_id:'main',record:{record_id:'direct',payload:{full:'🦀',value:null,output:''}}}],before:'opaque-b',after:'opaque-a'});
 if(mode==='t1174_rewound_hook')Object.assign(result,{
  nativeVersion:{fileIdentity:'file',branchId:'main',revision:12},
  records:[
   {revision:10,ordinal:0,branch_id:'main',record:{schema:'nexus.recording.hook.v1',kind:'nexus.recording.hook.v1',record_id:'hook_10',payload:{version:1,binding:r.binding,generation:'g1',event:{protocol:'nexus.agent-hook/v1',invocationId:'inv_10',binding:{agentId:'agent',runtimeId:'session',sessionId:'session'},document:{kind:'user_input',data:{text:'that is bullshit',promptId:'p1',clientMessageId:'claude_user:p1:100',parentUuid:'eda1b5db-b290-4327-97e7-999e7d43bab2'}}}}}},
   {revision:11,ordinal:0,branch_id:'main',record:{schema:'nexus.recording.hook.v1',kind:'nexus.recording.hook.v1',record_id:'hook_11',payload:{version:1,binding:r.binding,generation:'g1',event:{protocol:'nexus.agent-hook/v1',invocationId:'inv_11',binding:{agentId:'agent',runtimeId:'session',sessionId:'session'},document:{kind:'user_input',data:{text:'that is bullshit, lens should autot rust anything under there',promptId:'p2',clientMessageId:'claude_user:p2:200',parentUuid:'eda1b5db-b290-4327-97e7-999e7d43bab2',supersedesClientMessageId:'claude_user:p1:100'}}}}}},
   {revision:12,ordinal:0,branch_id:'main',record:{schema:'nexus.recording.hook.v1',kind:'nexus.recording.hook.v1',record_id:'hook_12',payload:{version:1,binding:r.binding,generation:'g1',event:{protocol:'nexus.agent-hook/v1',invocationId:'inv_12',binding:{agentId:'agent',runtimeId:'session',sessionId:'session'},document:{kind:'user_input',data:{text:'separate turn',promptId:'p3',clientMessageId:'claude_user:p3:300',parentUuid:'different-parent-uuid'}}}}}}
  ],
  before:'opaque-b',after:'opaque-a'
 });
 if(mode==='t1174_page_boundary'){
  if(r.query.direction==='before'){
   Object.assign(result,{
    nativeVersion:{fileIdentity:'file',branchId:'main',revision:11},
    records:[
     {revision:9,ordinal:0,branch_id:'main',record:{schema:'nexus.recording.hook.v1',kind:'nexus.recording.hook.v1',record_id:'hook_9',payload:{version:1,binding:r.binding,generation:'g1',event:{protocol:'nexus.agent-hook/v1',invocationId:'inv_9',binding:{agentId:'agent',runtimeId:'session',sessionId:'session'},document:{kind:'user_input',data:{text:'earlier turn',promptId:'p0',clientMessageId:'claude_user:p0:90',parentUuid:'prior-parent'}}}}}},
     {revision:10,ordinal:0,branch_id:'main',record:{schema:'nexus.recording.hook.v1',kind:'nexus.recording.hook.v1',record_id:'hook_10',payload:{version:1,binding:r.binding,generation:'g1',event:{protocol:'nexus.agent-hook/v1',invocationId:'inv_10',binding:{agentId:'agent',runtimeId:'session',sessionId:'session'},document:{kind:'user_input',data:{text:'that is bullshit',promptId:'p1',clientMessageId:'claude_user:p1:100',parentUuid:'eda1b5db-b290-4327-97e7-999e7d43bab2'}}}}}}
    ],
    before:'cur-9',after:'cur-10',has_before:false,has_after:true
   });
  }else{
   Object.assign(result,{
    nativeVersion:{fileIdentity:'file',branchId:'main',revision:11},
    records:[
     {revision:11,ordinal:0,branch_id:'main',record:{schema:'nexus.recording.hook.v1',kind:'nexus.recording.hook.v1',record_id:'hook_11',payload:{version:1,binding:r.binding,generation:'g1',event:{protocol:'nexus.agent-hook/v1',invocationId:'inv_11',binding:{agentId:'agent',runtimeId:'session',sessionId:'session'},document:{kind:'user_input',data:{text:'that is bullshit, lens should autot rust anything under there',promptId:'p2',clientMessageId:'claude_user:p2:200',parentUuid:'eda1b5db-b290-4327-97e7-999e7d43bab2',supersedesClientMessageId:'claude_user:p1:100'}}}}}}
    ],
    before:'cur-11',after:'cur-11',has_before:true,has_after:false
   });
  }
 }
 process.stdout.write(JSON.stringify({version:1,request_id:r.request_id,ok:true,result})+'\n');
});
process.stdin.on('end',()=>{if(mode==='slow_close')setTimeout(()=>process.exit(0),150);else process.exit(0);});
`;

function paths() {
  const directory = mkdtempSync(join(tmpdir(), "pact-direct-reader-")); directories.push(directory);
  const root = join(directory, "recordings"); mkdirSync(root, { mode: 0o700 });
  // The injected protocol child uses Node; qualify a private disposable executable
  // independently of the developer's possibly group-writable Node installation.
  const python = join(directory, "python"); writeFileSync(python, "#!/bin/sh\nexit 1\n", { mode: 0o700 });
  return { directory, config: { python, root, gatewayUrl: gateway }, log: join(directory, "requests.jsonl") };
}

async function fixture(mode: string | string[] = "ok", options: DirectRecordingReaderOptions = {}, serviceHealth?: RecordingServiceHealth) {
  const f = paths(); const children: ChildProcess[] = []; const closed = new Set<number>(); let live = 0; let peak = 0;
  const health = vi.fn<RecordingServiceHealth>(serviceHealth ?? (async b => ({ binding: b, state: "configured", error: null })));
  const launch: typeof spawn = ((_command: string, args: string[], spawnOptions: object) => {
    expect(args).toEqual(["-I", "-m", options.mode === "hook" ? "nexus_pact_recorder.hook_service" : "nexus_pact_recorder.pipeline_service", "--root", f.config.root, "--read-only"]);
    const behavior = Array.isArray(mode) ? mode[Math.min(children.length, mode.length - 1)]! : mode;
    const child = spawn(process.execPath, ["-e", protocolChild, f.log, behavior], spawnOptions);
    children.push(child); peak = Math.max(peak, ++live);
    child.once("close", () => { live--; closed.add(child.pid!); });
    return child;
  }) as typeof spawn;
  const reader = await createDirectRecordingReader(f.config, destination, health,
    { ...options, worker: { requestMs: 1000, closeMs: 300, ...options.worker, spawn: launch } });
  readers.push(reader);
  const requests = () => existsSync(f.log) ? readFileSync(f.log, "utf8").trim().split("\n").filter(Boolean).map(line => JSON.parse(line)) : [];
  return { ...f, reader, health, children, closed, requests, live: () => live, peak: () => peak };
}

afterEach(async () => {
  await Promise.all(readers.splice(0).map(reader => reader.close()));
  directories.splice(0).forEach(directory => rmSync(directory, { recursive: true, force: true }));
});

describe("direct recording read facade", () => {
  it("hook mode supplies only exact binding/query to the read-only service and no fabricated destination", async () => {
    const f = await fixture("page", { mode: "hook" });
    expect(await f.reader.status(binding)).toEqual({ version: 1, mode: "hook", binding, state: "configured", error: null });
    await f.reader.history(binding, query);
    expect(f.requests()).toEqual([{ version: 1, request_id: "1", op: "history", binding, query }]);
    expect(f.live()).toBe(0); expect(f.closed.size).toBe(1);
    expect(readdirSync(f.config.root)).toEqual([]);
  });
  it("reads only through a bounded read-only child with exact destination payload and joins normal close", async () => {
    const f = await fixture("page");
    const result = await f.reader.history(binding, query);
    expect(result).toEqual({ version: 1, binding, recordingId: "direct", nativeVersion: { fileIdentity: "file", branchId: "main", revision: 7 },
      records: [{ revision: 7, ordinal: 2, branch_id: "main", stepNumber: 98307, record: { record_id: "direct", payload: { full: "🦀", value: null, output: "" } } }],
      before: "opaque-b", after: "opaque-a", has_before: false, has_after: false });
    expect(f.requests()).toEqual([{ version: 1, request_id: "1", op: "history", binding, destination, query }]);
    expect(f.live()).toBe(0); expect(f.closed.size).toBe(1); expect(f.health).not.toHaveBeenCalled();
    expect(readdirSync(f.config.root)).toEqual([]);
  });

  it.each(["configured", "waiting", "active", "stopped", "retryable", "terminal", "unavailable"] as const)(
    "status projects actual service health %s without a child or native receipt", async state => {
      const error = ["retryable", "terminal", "unavailable"].includes(state) ? "native_unavailable" : null;
      const f = await fixture("ok", {}, async b => ({ binding: b, state, error }));
      expect(await f.reader.status(binding)).toEqual({ version: 1, mode: "direct", binding, destination, state, error });
      expect(f.children).toHaveLength(0); expect(readdirSync(f.config.root)).toEqual([]);
      expect(f.health).toHaveBeenCalledWith(binding, expect.any(AbortSignal));
      await f.reader.history(binding, query); expect(f.live()).toBe(0);
    });

  it.each([
    { state: "gap", error: "source_gap" }, { state: "active", error: "oops" }, { state: "terminal", error: null },
    { state: "retryable", error: "PRIVATE diagnostic /path" }, { state: "unavailable", error: "" },
    { state: "waiting", error: null, receipt: { anything: true } },
  ])("refuses malformed service health without spawning or leaking private values: %j", async value => {
    const f = await fixture("ok", {}, async b => ({ binding: b, ...value }) as never);
    await expect(f.reader.status(binding)).rejects.toMatchObject({ code: "recording_health_invalid" });
    expect(f.children).toHaveLength(0);
  });

  it("requires exact health binding and sanitizes callback failures", async () => {
    const f = await fixture("ok", {}, async b => ({ binding: { ...b, sessionId: "other" }, state: "active", error: null }));
    await expect(f.reader.status(binding)).rejects.toMatchObject({ code: "recording_health_invalid" });
    f.health.mockRejectedValueOnce(new Error("PRIVATE diagnostics"));
    await expect(f.reader.status(binding)).rejects.toMatchObject({ code: "recording_health_unavailable", message: "recording_health_unavailable" });
    expect(f.children).toHaveLength(0);
  });

  it("requires a callback and validates configuration/destination/options before filesystem effects", async () => {
    const f = paths(); const missing = join(f.directory, "not-created");
    for (const health of [undefined, null, {}]) {
      await expect(createDirectRecordingReader({ ...f.config, root: missing }, destination, health as never)).rejects.toMatchObject({ code: "recording_health_required" });
    }
    for (const patch of [{ gatewayUrl: "http:foreign" }, { root: "relative" }, { python: "relative" }, { extra: "unknown" }]) {
      await expect(createDirectRecordingReader({ ...f.config, root: missing, ...patch }, destination, async b => ({ binding: b, state: "configured", error: null })))
        .rejects.toMatchObject({ code: "recording_configuration_invalid" });
    }
    for (const target of [{ ...destination, generation: "" }, { ...destination, identity: "\ud800" }, { ...destination, extra: true }]) {
      await expect(createDirectRecordingReader({ ...f.config, root: missing }, target, async b => ({ binding: b, state: "configured", error: null })))
        .rejects.toMatchObject({ code: "recording_destination_invalid" });
    }
    for (const maxReaders of [0, 5, 1.5, NaN, true, null]) {
      await expect(createDirectRecordingReader(f.config, destination, async b => ({ binding: b, state: "configured", error: null }), { maxReaders: maxReaders as number }))
        .rejects.toMatchObject({ code: "recording_configuration_invalid" });
    }
    expect(existsSync(missing)).toBe(false);
  });

  it("refuses missing, public or symlinked roots without acquiring or creating root ownership", async () => {
    const f = paths(); const health: RecordingServiceHealth = async b => ({ binding: b, state: "configured", error: null });
    const missing = join(f.directory, "missing");
    await expect(createDirectRecordingReader({ ...f.config, root: missing }, destination, health)).rejects.toThrow();
    expect(existsSync(missing)).toBe(false);
    chmodSync(f.config.root, 0o755);
    await expect(createDirectRecordingReader(f.config, destination, health)).rejects.toThrow();
    chmodSync(f.config.root, 0o700);
    const alias = join(f.directory, "alias"); symlinkSync(f.config.root, alias);
    await expect(createDirectRecordingReader({ ...f.config, root: alias }, destination, health)).rejects.toThrow();
    expect(readdirSync(f.config.root)).toEqual([]);
  });

  it("refuses invalid binding/query and pre-aborted reads before a callback or child", async () => {
    const f = await fixture();
    for (const invalid of [{ ...binding, gateway: "http://foreign" }, { ...binding, agentId: "" }, { ...binding, sessionId: "\ud800" }, { ...binding, extra: true }]) {
      await expect(f.reader.history(invalid, query)).rejects.toMatchObject({ code: "recording_binding_invalid" });
      await expect(f.reader.status(invalid)).rejects.toMatchObject({ code: "recording_binding_invalid" });
    }
    for (const invalid of [{ ...query, cursor: "" }, { ...query, cursor: "x".repeat(4097) }, { ...query, direction: "wrong" },
      { ...query, limit: 201 }, { ...query, limit: true }, { ...query, limit: 1.5 }, { ...query, extra: true }]) {
      await expect(f.reader.history(binding, invalid as never)).rejects.toMatchObject({ code: "recording_query_invalid" });
    }
    const cancel = new AbortController(); cancel.abort();
    await expect(f.reader.history(binding, query, cancel.signal)).rejects.toMatchObject({ code: "recording_read_aborted", status: 499 });
    expect(f.children).toHaveLength(0); expect(f.health).not.toHaveBeenCalled();
  });

  it.each(["foreign", "version", "extra", "records", "too_many", "flags", "cursor", "native", "malformed"])(
    "rejects %s page protocol and joins the failed child", async mode => {
      const f = await fixture(mode);
      await expect(f.reader.history(binding, query)).rejects.toMatchObject({ code: "recording_protocol_invalid" });
      expect(f.live()).toBe(0);
    });

  it("preserves typed invalid-cursor failure without child diagnostics", async () => {
    const f = await fixture("failure");
    await expect(f.reader.history(binding, query)).rejects.toMatchObject({ code: "invalid_cursor", message: "invalid_cursor" });
    expect(f.live()).toBe(0);
  });

  it("aborts disconnected reads by killing and joining the actual child before slot recovery", async () => {
    const f = await fixture(["block", "ok"], { maxReaders: 1, worker: { requestMs: 60_000 } });
    const cancel = new AbortController();
    const pending = f.reader.history(binding, query, cancel.signal).catch(error => error);
    await expect.poll(() => f.requests().length).toBe(1);
    await expect(f.reader.history(binding, query)).rejects.toMatchObject({ code: "recording_read_capacity_reached", status: 429 });
    cancel.abort();
    await expect(f.reader.history(binding, query)).rejects.toMatchObject({ code: "recording_read_capacity_reached" });
    expect(await pending).toMatchObject({ code: "recording_read_aborted" });
    expect(f.live()).toBe(0); expect(f.closed.has(f.children[0]!.pid!)).toBe(true);
    await f.reader.history(binding, query); expect(f.peak()).toBe(1);
  });

  it("retains capacity during normal child shutdown", async () => {
    const f = await fixture(["slow_close", "ok"], { maxReaders: 1 });
    const pending = f.reader.history(binding, query);
    await expect.poll(() => f.requests().length).toBe(1);
    await expect(f.reader.history(binding, query)).rejects.toMatchObject({ code: "recording_read_capacity_reached" });
    await pending; expect(f.live()).toBe(0);
    await f.reader.history(binding, query); expect(f.peak()).toBe(1);
  });

  it("caps readers at four by default and close joins blocked children before settling", async () => {
    const f = await fixture("block", { worker: { requestMs: 60_000 } });
    const pending = Array.from({ length: 4 }, () => f.reader.history(binding, query).catch(error => error));
    await expect.poll(() => f.requests().length).toBe(4);
    await expect(f.reader.history(binding, query)).rejects.toMatchObject({ code: "recording_read_capacity_reached" });
    await f.reader.close(); expect(f.live()).toBe(0); expect(f.peak()).toBe(4);
    for (const failure of await Promise.all(pending)) expect(failure).toMatchObject({ code: "recording_reader_closed" });
    await expect(f.reader.history(binding, query)).rejects.toMatchObject({ code: "recording_reader_closed" });
    await expect(f.reader.status(binding)).rejects.toMatchObject({ code: "recording_reader_closed" });
  });

  it("aborts and joins pending health before close resolves, rejecting late health", async () => {
    let settle!: () => void; let signal: AbortSignal | undefined;
    const f = await fixture("ok", {}, (b, ownedSignal) => new Promise(resolve => {
      signal = ownedSignal; settle = () => resolve({ binding: b, state: "active", error: null });
    }));
    const pending = f.reader.status(binding).catch(error => error);
    await expect.poll(() => typeof settle).toBe("function");
    let closed = false; const closing = f.reader.close().then(() => { closed = true; });
    await Promise.resolve(); expect(signal?.aborted).toBe(true); expect(closed).toBe(false);
    settle(); await closing;
    expect(await pending).toMatchObject({ code: "recording_reader_closed" });
    expect(f.children).toHaveLength(0);
  });

  it.each([1, 4])("bounds pending health at %s and retains its slot until callback settlement", async maximum => {
    const settle: Array<() => void> = []; const signals: AbortSignal[] = [];
    const f = await fixture("ok", maximum === 4 ? {} : { maxReaders: maximum }, (b, signal) => new Promise(resolve => {
      signals.push(signal!); settle.push(() => resolve({ binding: b, state: "active", error: null }));
    }));
    const cancel = new AbortController();
    const pending = Array.from({ length: maximum }, (_, index) => f.reader.status(binding, index === 0 ? cancel.signal : undefined).catch(error => error));
    const excess = f.reader.status(binding).catch(error => error);
    try {
      await Promise.resolve();
      expect(f.health).toHaveBeenCalledTimes(maximum);
      expect(await excess).toMatchObject({ code: "recording_health_capacity_reached", status: 429 });
      cancel.abort(); expect(signals[0]!.aborted).toBe(true);
      await expect(f.reader.status(binding)).rejects.toMatchObject({ code: "recording_health_capacity_reached" });
      settle[0]!(); expect(await pending[0]).toMatchObject({ code: "recording_read_aborted" });
      const replacement = f.reader.status(binding);
      await Promise.resolve(); expect(f.health).toHaveBeenCalledTimes(maximum + 1);
      settle.at(-1)!(); expect(await replacement).toMatchObject({ state: "active" });
    } finally { settle.forEach(resolve => resolve()); await Promise.all(pending); await excess; }
    expect(f.children).toHaveLength(0);
  });

  it("registers health before invoking a callback that reentrantly closes the reader", async () => {
    let settle!: () => void; let closing!: Promise<void>; let closed = false;
    const f = await fixture("ok", {}, b => {
      closing = f.reader.close().then(() => { closed = true; });
      return new Promise(resolve => { settle = () => resolve({ binding: b, state: "active", error: null }); });
    });
    const pending = f.reader.status(binding).catch(error => error);
    try {
      expect(f.health).not.toHaveBeenCalled();
      await Promise.resolve(); await Promise.resolve();
      expect(f.health).toHaveBeenCalledTimes(1); expect(closed).toBe(false);
    } finally {
      await Promise.resolve(); settle(); await closing;
    }
    expect(await pending).toMatchObject({ code: "recording_reader_closed" });
    expect(closed).toBe(true);
  });

  it("freezes caller binding/query/config/destination across awaits without sharing callback mutation", async () => {
    const f = paths(); const selected = { ...binding }; const configured = { ...destination }; let release!: () => void;
    const reader = await createDirectRecordingReader(f.config, configured, async b => {
      await new Promise<void>(resolve => { release = resolve; }); return { binding: b, state: "waiting", error: null };
    }); readers.push(reader);
    const pending = reader.status(selected); selected.sessionId = "changed"; configured.generation = "changed"; f.config.gatewayUrl = "http://changed";
    await expect.poll(() => typeof release).toBe("function"); release();
    expect(await pending).toEqual({ version: 1, mode: "direct", binding, destination, state: "waiting", error: null });
    const child = await fixture("page"); const source = { ...binding }; const selection = { ...query, cursor: "opaque-cursor" };
    const history = child.reader.history(source, selection); source.agentId = "changed"; selection.cursor = "changed";
    await history; expect(child.requests()[0]).toMatchObject({ binding, query: { ...query, cursor: "opaque-cursor" } });
  });

  it("prunes superseded Claude user_input siblings from saved history across reader restarts", async () => {
    const first = await fixture("t1174_rewound_hook", { mode: "hook" });
    const page1 = await first.reader.history(binding, query) as { records: Array<{ revision: number; record: { payload: { event: { document: { data: { text: string; clientMessageId: string } } } } } }> };
    expect(page1.records.map(r => r.revision)).toEqual([11, 12]);
    expect(page1.records.map(r => r.record.payload.event.document.data.text)).toEqual([
      "that is bullshit, lens should autot rust anything under there",
      "separate turn",
    ]);

    // Simulate Gateway restart with a fresh direct reader instance: active-branch pruning is stateless and deterministic.
    const restarted = await fixture("t1174_rewound_hook", { mode: "hook" });
    const page2 = await restarted.reader.history(binding, query) as typeof page1;
    expect(page2.records.map(r => r.revision)).toEqual([11, 12]);
    expect(page2.records.map(r => r.record.payload.event.document.data.clientMessageId)).toEqual([
      "claude_user:p2:200",
      "claude_user:p3:300",
    ]);

    // Also prune a trailing superseded user_input when its replacement sits immediately across a `before` page boundary.
    const boundary = await fixture("t1174_page_boundary", { mode: "hook" });
    const olderPage = await boundary.reader.history(binding, { cursor: "cur-11", direction: "before", limit: 2 }) as typeof page1;
    expect(olderPage.records.map(r => r.revision)).toEqual([9]);
    expect(olderPage.records.map(r => r.record.payload.event.document.data.text)).toEqual(["earlier turn"]);
  });
});
