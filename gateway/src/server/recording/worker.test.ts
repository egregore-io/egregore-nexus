// @vitest-environment node
import { describe, expect, it } from "vitest";
import { spawn } from "node:child_process";
import { RecorderProcess } from "./worker";

const fake = `let buf='';process.stdin.setEncoding('utf8');process.stdin.on('data',s=>{buf+=s;let n;while((n=buf.indexOf('\\n'))>=0){const r=JSON.parse(buf.slice(0,n));buf=buf.slice(n+1);if(r.op==='bad'){process.stdout.write('invalid\\n');continue;}process.stdout.write(JSON.stringify({version:1,request_id:r.request_id,ok:true,result:r.op==='close'?{closed:true}:{value:r.op}})+'\\n');if(r.op==='close')setTimeout(()=>process.exit(0),40);}});process.stdin.on('end',()=>process.exit(0));`;
const launch: typeof spawn = ((command: string, args: string[], options: object) => {
  expect(command).toBe("/qualified/python");
  expect(args.slice(0, 3)).toEqual(["-I", "-m", "nexus_pact_recorder.service"]);
  return spawn(process.execPath, ["-e", fake], { ...options, cwd: process.cwd() });
}) as typeof spawn;

describe("private worker transport", () => {
  it("correlates bounded JSONL responses and joins actual close", async () => {
    const worker = new RecorderProcess({ python: "/qualified/python", root: "/private" }, false, { spawn: launch });
    expect(await worker.request("status")).toEqual({ value: "status" });
    await worker.close(); expect(worker.exited).toBe(true);
    await expect(worker.request("status")).rejects.toThrow();
  });
  it("refuses malformed output and still owns cleanup", async () => {
    const worker = new RecorderProcess({ python: "/qualified/python", root: "/private" }, false, { spawn: launch });
    await expect(worker.request("bad")).rejects.toThrow("recording_protocol_invalid");
    await worker.close(); expect(worker.exited).toBe(true);
  });
  it("read-only workers receive --read-only and exit on stdin close", async () => {
    const readLaunch: typeof spawn = ((command: string, args: string[], options: object) => {
      expect(args).toContain("--read-only"); return launch(command, args, options);
    }) as typeof spawn;
    const worker = new RecorderProcess({ python: "/qualified/python", root: "/private" }, true, { spawn: readLaunch });
    expect(await worker.request("history")).toEqual({ value: "history" });
    await worker.close(); expect(worker.exited).toBe(true);
  });
  it("selects only the explicit direct pipeline module", async () => {
    const pipelineLaunch: typeof spawn = ((command: string, args: string[], options: object) => {
      expect(args.slice(0, 3)).toEqual(["-I", "-m", "nexus_pact_recorder.pipeline_service"]);
      return spawn(process.execPath, ["-e", fake], { ...options, cwd: process.cwd() });
    }) as typeof spawn;
    const worker = new RecorderProcess({ python: "/qualified/python", root: "/private" }, false,
      { spawn: pipelineLaunch, module: "pipeline_service" });
    try { expect(await worker.request("status")).toEqual({ value: "status" }); }
    finally { await worker.close(); }
    expect(() => new RecorderProcess({ python: "/qualified/python", root: "/private" }, false,
      { module: "arbitrary.module" as never })).toThrow("recording_worker_module_invalid");
  });
  it("termination rejects pending requests and joins actual process close", async () => {
    const worker = new RecorderProcess({ python: "/qualified/python", root: "/private" }, false, {
      spawn: ((_command: string, _args: string[], options: object) => spawn(process.execPath,
        ["-e", "process.stdin.resume();setInterval(()=>{},1000)"], { ...options, cwd: process.cwd() })) as typeof spawn,
      requestMs: 60_000,
    });
    const pending = worker.request("process");
    const rejected = expect(pending).rejects.toMatchObject({ code: "recording_worker_closed" });
    await worker.terminate(); await rejected;
    expect(worker.exited).toBe(true);
    await worker.close();
  });
});
