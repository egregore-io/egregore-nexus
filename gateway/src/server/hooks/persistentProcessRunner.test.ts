import { cpSync, existsSync, mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { execFileSync } from "node:child_process";
import { tmpdir } from "node:os";
import { basename, dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { once } from "node:events";
import { createServer } from "node:net";

import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";

import { PersistentProcessRunner } from "./persistentProcessRunner";
import { processThenWrite } from "./processingAdapter";

const generation = "program_sha256_fixture";
const repository = resolve(dirname(fileURLToPath(import.meta.url)), "../../../..");
function request(): any {
  return JSON.parse(readFileSync(join(repository, "core/crates/nexus-contracts/fixtures/processing.v1.json"), "utf8"));
}
const echo = `const readline=require('node:readline'); readline.createInterface({input:process.stdin}).on('line',line=>{const r=JSON.parse(line); const {protocol,requestId,invocationId,generation}=r; process.stdout.write(JSON.stringify({protocol,requestId,invocationId,generation,result:{action:'continue'}})+'\\n');});`;
const runners: PersistentProcessRunner[] = [];
const directories: string[] = [];
let wheelDirectory: string;
let installedPython: string;
beforeAll(() => {
  wheelDirectory = mkdtempSync(join(tmpdir(), "nexus-wheel-test-"));
  cpSync(join(repository, "sdk/python"), join(wheelDirectory, "sdk"), {
    recursive: true,
    // Copied build outputs receive fresh mtimes and can hide changed source
    // from setuptools' incremental copy. Only build the current SDK source.
    filter: source => !["build", "__pycache__"].includes(basename(source)) && !basename(source).endsWith(".egg-info"),
  });
  const uv = process.env.NEXUS_TEST_UV?.trim() || "uv";
  const python = process.env.NEXUS_TEST_PYTHON?.trim() || "python3";
  const settings = { env: { ...process.env, UV_LINK_MODE: "copy" }, stdio: "pipe" as const };
  execFileSync(uv, ["build", "--offline", "--python", python, "--wheel", "--out-dir", join(wheelDirectory, "wheels"), join(wheelDirectory, "sdk")], settings);
  execFileSync(uv, ["venv", "--python", python, join(wheelDirectory, "venv")], settings);
  installedPython = join(wheelDirectory, "venv/bin/python");
  const wheel = readdirSync(join(wheelDirectory, "wheels")).find(name => name.endsWith(".whl"))!;
  execFileSync(uv, ["pip", "install", "--offline", "--no-deps", "--python", installedPython, join(wheelDirectory, "wheels", wheel)], settings);
  const venvPythonLib = readdirSync(join(wheelDirectory, "venv/lib")).find(name => name.startsWith("python"))!;
  for (const file of ["__init__.py", "hooks/__init__.py", "hooks/events.py", "hooks/runner.py"]) {
    expect(readFileSync(join(wheelDirectory, "venv/lib", venvPythonLib, "site-packages/egregore_nexus", file)))
      .toEqual(readFileSync(join(repository, "sdk/python/src/egregore_nexus", file)));
  }
}, 20_000);
afterAll(() => { if (wheelDirectory) rmSync(wheelDirectory, { recursive: true, force: true }); });
function runner(source = echo, extra: Record<string, unknown> = {}): PersistentProcessRunner {
  const directory = mkdtempSync(join(tmpdir(), "nexus-process-test-")); directories.push(directory);
  const file = join(directory, "worker.cjs"); writeFileSync(file, source);
  const worker = new PersistentProcessRunner({ command: [process.execPath, file], generation, ...extra });
  runners.push(worker); return worker;
}
afterEach(async () => {
  await Promise.all(runners.splice(0).map(worker => worker.close()));
  directories.splice(0).forEach(directory => rmSync(directory, { recursive: true, force: true }));
});

describe("persistent local process runner", () => {
  function pythonRunner(source: string): PersistentProcessRunner {
    const directory = mkdtempSync(join(tmpdir(), "nexus-python-worker-")); directories.push(directory);
    const script = join(directory, "entry.py"); writeFileSync(script, source);
    const worker = new PersistentProcessRunner({ command: [installedPython, "-I", "-m", "egregore_nexus.hooks.runner",
      "--script", script, "--generation", generation], generation }); runners.push(worker); return worker;
  }

  it("admits the shared producer shapes through the new installed isolated wheel", async () => {
    const shapes = JSON.parse(readFileSync(join(repository,
      "core/crates/nexus-contracts/fixtures/processing.producers.v1.json"), "utf8"));
    const worker = pythonRunner(`from egregore_nexus.hooks import output_hook, HookResult
from egregore_nexus.hooks.events import _thaw
@output_hook
def output(event):
    document = _thaw(event.document)
    if document['kind'] == 'plan' and 'text' in document['data']:
        return event.replace_text('installed:🦀')
    return HookResult({'action': 'replace', 'document': document})
`);
    const pid = worker.pid;
    for (const [index, value] of shapes.valid.entries()) {
      const req = request(); req.requestId = `producer_${index}`; req.document = value.document;
      await processThenWrite(req, event => worker.invoke(event), async prepared => {
        expect(prepared.originalDocument).toEqual(value.document);
        const expected = structuredClone(value.document);
        if (expected.kind === "plan" && Object.hasOwn(expected.data, "text")) expected.data.text = "installed:🦀";
        expect(prepared.resolution.document).toEqual(expected);
        expect(prepared.handlerApplied).toBe(true);
      });
      expect(worker.pid).toBe(pid);
    }
  });

  it("invokes the installed SDK wheel without PACT/httpx, blocks writer, then uses the same PID", async () => {
    const server = createServer(); server.listen(0, "127.0.0.1"); await once(server, "listening");
    const address = server.address() as { port: number };
    const connection = once(server, "connection");
    const worker = pythonRunner(`from egregore_nexus.hooks import output_hook
import sys, socket, os
assert 'egregore_nexus.reader' not in sys.modules
assert 'httpx' not in sys.modules
assert 'pact' not in sys.modules
calls = 0
@output_hook
async def output(event):
    global calls
    calls += 1
    if calls == 1:
        with socket.create_connection(('127.0.0.1', ${address.port})) as latch:
            latch.recv(1)
    return event.replace_text(f'{os.getpid()}:{calls}:🦀')
`);
    let writes = 0; const pid = worker.pid;
    const pending = processThenWrite(request(), value => worker.invoke(value), async prepared => {
      writes++; expect(prepared.resolution.document.data.text).toBe(`${pid}:1:🦀`);
    });
    const [socket] = await connection;
    expect(writes).toBe(0); socket.write("r"); await pending; expect(writes).toBe(1);
    const second = request(); second.requestId = "attempt_2";
    const result: any = await worker.invoke(second);
    expect(result.result.document.data.text).toBe(`${pid}:2:🦀`); expect(worker.pid).toBe(pid);
    await worker.close(); expect(existsSync(`/proc/${pid}`)).toBe(false);
    server.close();
  });

  it("isolates Python and buffered libc stdout from the protocol", async () => {
    const worker = pythonRunner(`from egregore_nexus.hooks import output_hook
import ctypes
libc = ctypes.CDLL(None)
print('private diagnostic')
libc.puts(b'buffered native diagnostic')
libc.fflush(None)
@output_hook
def output(event):
    print('private callback diagnostic')
    return event.continue_()
`);
    const response: any = await worker.invoke(request());
    expect(response.result).toEqual({ action: "continue" });
    expect(JSON.stringify(response)).not.toContain("diagnostic");
  });

  it("fences a GIL-held native fd1 write over pipe capacity without deadlock", async () => {
    const worker = pythonRunner(`from egregore_nexus.hooks import output_hook
import ctypes
libc = ctypes.PyDLL(None)
libc.write.argtypes = [ctypes.c_int, ctypes.c_void_p, ctypes.c_size_t]
libc.write.restype = ctypes.c_ssize_t
@output_hook
def output(event):
    value = ctypes.create_string_buffer(b'x' * (2 * 1024 * 1024))
    libc.write(1, value, len(value))
    return event.continue_()
`);
    await expect(worker.invoke(request())).rejects.toMatchObject({ code: "invalid_result" });
    await worker.closed; expect(existsSync(`/proc/${worker.pid}`)).toBe(false);
  });

  it("keeps one child for serial invocations and writes only once after processing", async () => {
    const worker = runner(); const pid = worker.pid;
    let writes = 0;
    await processThenWrite(request(), value => worker.invoke(value), async () => { writes++; });
    const second = request(); second.requestId = "attempt_2";
    await worker.invoke(second);
    expect(worker.pid).toBe(pid); expect(writes).toBe(1);
  });

  it("rejects cached old replies even when callers reuse attempt and work IDs", async () => {
    const worker = runner(`let cached; require('node:readline').createInterface({input:process.stdin}).on('line',line=>{
      if (!cached) { const r=JSON.parse(line); const {protocol,requestId,invocationId,generation}=r;
        r.document.data.text='old result'; cached=JSON.stringify({protocol,requestId,invocationId,generation,result:{action:'replace',document:r.document}})+'\\n'; }
      process.stdout.write(cached); });`);
    const first = request(); first.document.data.text = "first document";
    const second = request(); second.document.data.text = "different document";
    await worker.invoke(first);
    await expect(worker.invoke(second)).rejects.toMatchObject({ code: "identity_mismatch" });
    await worker.closed; expect(existsSync(`/proc/${worker.pid}`)).toBe(false);
    expect(second.document.data.text).toBe("different document");
  });

  it("validates stale private-error wire identity before mapping its code", async () => {
    const worker = runner(`let stale; require('node:readline').createInterface({input:process.stdin}).on('line',line=>{
      const r=JSON.parse(line); const {protocol,requestId,invocationId,generation}=r;
      if(stale) process.stdout.write(stale); else {
        stale=JSON.stringify({protocol,requestId,invocationId,generation,error:{code:'backpressure'}})+'\\n';
        process.stdout.write(JSON.stringify({protocol,requestId,invocationId,generation,result:{action:'continue'}})+'\\n'); }});`);
    await worker.invoke(request());
    await expect(worker.invoke(request())).rejects.toMatchObject({ code: "identity_mismatch", retryable: false });
    await worker.closed; expect(existsSync(`/proc/${worker.pid}`)).toBe(false);
  });

  it("remaps distinct wire attempts back to repeated caller IDs without mutating requests", async () => {
    const worker = runner(`require('node:readline').createInterface({input:process.stdin}).on('line',line=>{
      const r=JSON.parse(line); const {protocol,requestId,invocationId,generation}=r;
      r.document.data.text=requestId; process.stdout.write(JSON.stringify({protocol,requestId,invocationId,generation,result:{action:'replace',document:r.document}})+'\\n'); });`);
    const first = request(); const original = structuredClone(first);
    const response1: any = await worker.invoke(first);
    const response2: any = await worker.invoke(first);
    expect(first).toEqual(original);
    expect(response1.requestId).toBe(first.requestId); expect(response2.requestId).toBe(first.requestId);
    expect(response1.invocationId).toBe(first.invocationId); expect(response2.invocationId).toBe(first.invocationId);
    expect(response1.result.document.data.text).not.toBe(first.requestId);
    expect(response1.result.document.data.text).not.toBe(response2.result.document.data.text);
    expect(Buffer.byteLength(response2.result.document.data.text)).toBeLessThanOrEqual(64);
    expect(response2.result.document.data.image).toEqual(first.document.data.image);
  });

  it("passes an opaque attempt ID but unchanged work and content to the installed Python callback", async () => {
    const worker = pythonRunner(`from egregore_nexus.hooks import output_hook
@output_hook
def output(event):
    assert event.protocol == 'nexus.processing/v1'
    assert event.invocation_id == 'work_1'
    assert event.generation == 'program_sha256_fixture'
    assert event.request_id != 'attempt_1'
    assert len(event.request_id.encode('utf-8')) <= 64
    assert dict(event.binding) == {'agentId': 'a_fixture', 'runtimeId': 'r_fixture', 'sessionId': 's_fixture'}
    assert event.document['kind'] == 'text'
    assert event.document['data']['text'] == ''
    assert event.document['data']['optional'] is None
    assert event.document['data']['image']['data'] == 'AA=='
    assert 'purpose' not in event.document
    return event.replace_text(event.request_id)
`);
    const caller = request(); const before = structuredClone(caller);
    const first: any = await worker.invoke(caller); const second: any = await worker.invoke(caller);
    expect(first.requestId).toBe(caller.requestId); expect(second.requestId).toBe(caller.requestId);
    expect(first.result.document.data.text).not.toBe(second.result.document.data.text);
    expect(caller).toEqual(before);
  });

  it("keeps active work healthy when undispatched queued work is cancelled, and rejects the exact 17th call", async () => {
    const server = createServer(); server.listen(0, "127.0.0.1"); await once(server, "listening");
    const { port } = server.address() as { port: number }; const connection = once(server, "connection");
    const worker = runner(`let count=0; require('node:readline').createInterface({input:process.stdin}).on('line',line=>{
      const r=JSON.parse(line); const {protocol,requestId,invocationId,generation}=r; count++;
      r.document.data.text=String(count)+':'+requestId;
      const reply=()=>process.stdout.write(JSON.stringify({protocol,requestId,invocationId,generation,result:{action:'replace',document:r.document}})+'\\n');
      if(count===1){const socket=require('node:net').connect(${port},'127.0.0.1'); socket.once('data',()=>{reply(); socket.end();});} else reply(); });`);
    const first = worker.invoke(request()); const [socket] = await connection;
    const abort = new AbortController(); const cancelled = worker.invoke(request(), { signal: abort.signal });
    const rejected = expect(cancelled).rejects.toMatchObject({ code: "unavailable" }); abort.abort(); await rejected;
    const admitted = Array.from({ length: 15 }, () => worker.invoke(request()));
    await expect(worker.invoke(request())).rejects.toMatchObject({ code: "backpressure", retryable: true });
    expect(existsSync(`/proc/${worker.pid}`)).toBe(true);
    socket.write("release"); const values: any[] = await Promise.all([first, ...admitted]);
    expect(values.map(value => value.result.document.data.text.split(':')[0])).toEqual(Array.from({ length: 16 }, (_, i) => String(i + 1)));
    expect(values.map(value => value.result.document.data.text.split('_').at(-1))).toEqual(Array.from({ length: 16 }, (_, i) => String(i + 1)));
    const last: any = await worker.invoke(request()); expect(last.result.document.data.text.split(':')[0]).toBe("17");
    expect(last.result.document.data.text).toMatch(/_17$/);
    server.close();
  });

  it("retires the worker on safe integer attempt-counter exhaustion", async () => {
    const worker = runner();
    (worker as unknown as { attemptCounter: number }).attemptCounter = Number.MAX_SAFE_INTEGER;
    await expect(worker.invoke(request())).rejects.toMatchObject({ code: "unavailable" });
    await worker.closed; expect(existsSync(`/proc/${worker.pid}`)).toBe(false);
  });

  it("applies the frame limit after replacing the original caller attempt ID", async () => {
    const worker = runner(); const value = request(); value.requestId = "a";
    const size = Buffer.byteLength(JSON.stringify(value) + "\n");
    value.document.data.text = "x".repeat(8 * 1024 * 1024 - size);
    expect(Buffer.byteLength(JSON.stringify(value) + "\n")).toBe(8 * 1024 * 1024);
    await expect(worker.invoke(value)).rejects.toMatchObject({ code: "invalid_request" });
    await worker.closed;
  });

  it("revalidates the remapped caller response against the outward frame limit", async () => {
    const worker = runner(`require('node:readline').createInterface({input:process.stdin}).on('line',line=>{
      const r=JSON.parse(line); const {protocol,requestId,invocationId,generation}=r;
      const response={protocol,requestId,invocationId,generation,result:{action:'replace',document:r.document}};
      const size=Buffer.byteLength(JSON.stringify(response)+'\\n');
      r.document.data.text='x'.repeat(8*1024*1024-size); process.stdout.write(JSON.stringify(response)+'\\n'); });`);
    const value = request(); value.requestId = "a".repeat(4096);
    expect(await worker.invoke(value).then(() => "resolved", error => error.code)).toBe("invalid_result");
    await worker.closed;
  });

  it("blocks the destination behind a real callback latch", async () => {
    const server = createServer(); server.listen(0, "127.0.0.1"); await once(server, "listening");
    const address = server.address() as { port: number };
    const connected = once(server, "connection");
    const worker = runner(`const net=require('node:net'); const rl=require('node:readline');
      rl.createInterface({input:process.stdin}).on('line',line=>{const r=JSON.parse(line);
        const socket=net.connect(${address.port},'127.0.0.1'); socket.once('data',()=>{
          const {protocol,requestId,invocationId,generation}=r;
          process.stdout.write(JSON.stringify({protocol,requestId,invocationId,generation,result:{action:'continue'}})+'\\n'); socket.end();});});`);
    let writes = 0;
    const operation = processThenWrite(request(), value => worker.invoke(value), async () => { writes++; });
    const [socket] = await connected; expect(writes).toBe(0); socket.write("release");
    await operation; expect(writes).toBe(1); server.close();
  });

  it("handles split Unicode UTF8 and large duplex stdin backpressure", async () => {
    const worker = runner(`const rl=require('node:readline'); rl.createInterface({input:process.stdin}).on('line',line=>{
      const r=JSON.parse(line); const {protocol,requestId,invocationId,generation}=r;
      r.document.data.text='🦀'; const b=Buffer.from(JSON.stringify({protocol,requestId,invocationId,generation,result:{action:'replace',document:r.document}})+'\\n');
      const n=b.indexOf(Buffer.from('🦀')); process.stdout.write(b.subarray(0,n+1)); setImmediate(()=>process.stdout.write(b.subarray(n+1)));});`);
    const value = request(); value.document.data.text = "x".repeat(5 * 1024 * 1024);
    const response: any = await worker.invoke(value);
    expect(response.result.document.data.text).toBe("🦀");
  });

  it.each([
    ["r.generation='stale'", "identity_mismatch"],
    ["r.requestId='other'", "identity_mismatch"],
    ["r.invocationId='other'", "identity_mismatch"],
    ["r.protocol='wrong'", "invalid_result"],
    ["delete r.result", "invalid_result"],
    ["r.result={action:'unknown'}", "invalid_result"],
    ["r.error={code:'invalid_result'}; delete r.result", "invalid_result"],
    ["r.error={code:'unavailable',message:'secret'}; delete r.result", "invalid_result"],
    ["r.error={code:'unknown'}; delete r.result", "invalid_result"],
  ])("fences bad responses: %s", async (edit, code) => {
    const actual = runner(`require('node:readline').createInterface({input:process.stdin}).on('line',line=>{
      const q=JSON.parse(line); const {protocol,requestId,invocationId,generation}=q;
      const r={protocol,requestId,invocationId,generation,result:{action:'continue'}}; ${edit}; process.stdout.write(JSON.stringify(r)+'\\n');});`);
    await expect(actual.invoke(request())).rejects.toMatchObject({ code });
    await actual.closed;
    await expect(actual.invoke(request())).rejects.toMatchObject({ code: "unavailable" });
  });

  it.each([
    "process.stdout.write('unsolicited\\n')",
    "process.stdout.write('x'.repeat(8*1024*1024)+'\\n')",
    "process.stdout.write(Buffer.from([255,10]))",
    "process.stderr.write('x'.repeat(65537))",
    "process.exit(3)",
  ])("fences output/diagnostic/crash faults without secret exposure", async source => {
    const worker = runner(source); const pending = worker.invoke(request());
    await expect(pending).rejects.toHaveProperty("code"); await worker.closed;
    await expect(worker.invoke(request())).rejects.toThrow("local processing unavailable");
  });

  it("fences multiple replies before result publication", async () => {
    const worker = runner(echo.replace("process.stdout.write(JSON.stringify", "process.stdout.write(JSON.stringify").replace("+'\\n');", "+'\\n'+JSON.stringify({protocol,requestId,invocationId,generation,result:{action:'continue'}})+'\\n');"));
    await expect(worker.invoke(request())).rejects.toMatchObject({ code: "invalid_result" });
  });

  it("rejects duplicate JSON keys instead of silently choosing authority", async () => {
    const worker = runner(echo.replace("JSON.stringify({protocol,requestId,invocationId,generation,result:{action:'continue'}})",
      "JSON.stringify({protocol,requestId,invocationId,generation,result:{action:'continue'}}).replace('\\\"action\\\":\\\"continue\\\"','\\\"action\\\":\\\"bad\\\",\\\"action\\\":\\\"continue\\\"')"));
    await expect(worker.invoke(request())).rejects.toMatchObject({ code: "invalid_result" });
  });

  it("fences a partial reply without inflating the attempt timeout", async () => {
    const worker = runner("process.stdin.once('data',()=>process.stdout.write('{')); process.stdin.resume();", { timeoutMs: 100 });
    await expect(worker.invoke(request())).rejects.toMatchObject({ code: "invalid_result" });
    await worker.closed; expect(existsSync(`/proc/${worker.pid}`)).toBe(false);
  });

  it("fences an unsolicited late reply after a completed invocation", async () => {
    const server = createServer(); server.listen(0, "127.0.0.1"); await once(server, "listening");
    const { port } = server.address() as { port: number }; const connection = once(server, "connection");
    const worker = runner(echo.replace("process.stdout.write(JSON.stringify", `const socket=require('node:net').connect(${port},'127.0.0.1');
      socket.once('data',()=>process.stdout.write('late frame\\n')); process.stdout.write(JSON.stringify`));
    const operation = worker.invoke(request()); const [socket] = await connection;
    await operation; socket.write("release-late"); await worker.closed;
    await expect(worker.invoke(request())).rejects.toMatchObject({ code: "unavailable" });
    socket.destroy(); server.close();
  });

  it("joins timeout, cancellation and close, settles bounded queued calls", async () => {
    for (const reason of ["timeout", "cancel", "close"]) {
      const worker = runner("process.stdin.resume(); setInterval(()=>{},1000)", { timeoutMs: 100 });
      const pid = worker.pid!;
      const abort = new AbortController();
      const calls = [worker.invoke(request(), { signal: abort.signal })];
      for (let i = 0; i < 16; i++) calls.push(worker.invoke(request()));
      const settled = Promise.allSettled(calls);
      if (reason === "cancel") abort.abort();
      if (reason === "close") await worker.close();
      await settled; await worker.closed;
      expect(existsSync(`/proc/${pid}`)).toBe(false);
      await worker.close();
    }
  });

  it("fences and joins a same-group descendant with independent stdio after successful EOF", async () => {
    const directory = mkdtempSync(join(tmpdir(), "nexus-eof-descendant-"));
    directories.push(directory);
    const marker = join(directory, "descendant");
    const worker = runner(echo + `
      process.stdin.once('end', () => {
        const child = require('node:child_process').spawn(process.execPath, ['-e','setInterval(() => {}, 10000)'], {stdio:'ignore'});
        require('node:fs').writeFileSync(${JSON.stringify(marker)}, String(child.pid));
        child.unref();
      });
    `);
    runners.splice(runners.indexOf(worker), 1);
    try {
      await worker.invoke(request());
      await expect(worker.close("finalize")).rejects.toThrow();
      expect(() => process.kill(-worker.pid!, 0)).toThrowError(expect.objectContaining({ code: "ESRCH" }));
    } finally {
      if (existsSync(marker)) {
        try { process.kill(Number(readFileSync(marker, "utf8")), "SIGKILL"); } catch { /* already reaped */ }
      }
      await worker.close().catch(() => {});
    }
  });

  it("tears down ordinary inherited-pipe descendants before close settles", async () => {
    const server = createServer(); server.listen(0, "127.0.0.1"); await once(server, "listening");
    const { port } = server.address() as { port: number };
    const connection = once(server, "connection");
    const worker = runner(`require('node:child_process').spawn(process.execPath,['-e',
      "const s=require('node:net').connect(${port},'127.0.0.1',()=>s.write(String(process.pid))); setInterval(()=>{},1000)"],
      {stdio:['ignore','inherit','inherit']}); process.stdin.resume(); setInterval(()=>{},1000);`);
    const [socket] = await connection; const [data] = await once(socket, "data");
    const descendant = Number(data.toString());
    const descendantClosed = once(socket, "close");
    const call = worker.invoke(request()); const settled = Promise.allSettled([call]);
    let watchdog: ReturnType<typeof setTimeout> | undefined;
    try {
      await Promise.race([worker.close(), new Promise((_, reject) => {
        watchdog = setTimeout(() => reject(new Error("close did not join inherited pipes")), 1000);
      })]);
      await descendantClosed; await settled;
      expect(existsSync(`/proc/${worker.pid}`)).toBe(false);
    } finally {
      clearTimeout(watchdog);
      try { process.kill(descendant, "SIGKILL"); } catch { /* already terminated */ }
      socket.destroy(); server.close();
    }
  });

  it("maps structured private failures and never includes command/env/source", async () => {
    const worker = runner(echo.replace("result:{action:'continue'}", "error:{code:'backpressure'}"));
    await expect(worker.invoke(request())).rejects.toMatchObject({ code: "backpressure", retryable: true });
    const bad = new PersistentProcessRunner({ command: ["/nonexistent/secret-source"], generation }); runners.push(bad);
    await expect(bad.invoke(request())).rejects.toThrow("local processing unavailable");
  });
});
