// @vitest-environment node
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { chmodSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import { AgentEventHook } from "../hooks/agentEventHook";
import { PersistentProcessRunner, PROCESSING_BATCH_PROTOCOL } from "../hooks/persistentProcessRunner";
import { ProcessingAdapterError } from "../hooks/processingAdapter";
import { HookRecordingHealth } from "./hookService";
import { DEFAULT_BATCH_SIZE, DEFAULT_FLUSH_INTERVAL_MS } from "./hotCacheSqlite";

const gateway = "http://127.0.0.1:4321";
const laneA = { gateway, agentId: "a_batch_a", sessionId: "s_batch_a" };
const laneB = { gateway, agentId: "a_batch_b", sessionId: "s_batch_b" };

function makeEvent(
  invocationId: string,
  target = laneA,
  kind: "text" | "turn_end" = "text",
  text = `payload-${invocationId}`,
) {
  return {
    protocol: "nexus.agent-hook/v1",
    invocationId,
    binding: {
      agentId: target.agentId,
      runtimeId: target.sessionId,
      sessionId: target.sessionId,
    },
    document: kind === "turn_end"
      ? { kind: "turn_end", data: { status: "completed" } }
      : { kind: "text", data: { text } },
  };
}

const tempDirs: string[] = [];
const hooksToClose: AgentEventHook[] = [];
const runnersToClose: PersistentProcessRunner[] = [];

function createTempDir(): string {
  const dir = mkdtempSync(join(tmpdir(), "nexus-hook-batch-"));
  tempDirs.push(dir);
  return dir;
}

function createBatchScriptHook(dir: string, scriptSource: string, timeoutMs = 5_000): AgentEventHook {
  const scriptPath = join(dir, "batch-worker.cjs");
  writeFileSync(scriptPath, scriptSource, "utf8");
  const hook = new AgentEventHook({
    command: [process.execPath, scriptPath],
    generation: "nexus-pact-hook-v1",
    timeoutMs,
  });
  hooksToClose.push(hook);
  return hook;
}

afterEach(async () => {
  vi.useRealTimers();
  await Promise.allSettled(hooksToClose.splice(0).map(hook => hook.close()));
  await Promise.allSettled(runnersToClose.splice(0).map(runner => runner.close()));
  for (const dir of tempDirs.splice(0)) {
    rmSync(dir, { recursive: true, force: true });
  }
  vi.restoreAllMocks();
});

describe("per-lane batching, 500ms-1s flush window, and batch IPC framing", () => {
  it("coalesces normal events for the 750ms flush window (within 500ms-1s target) into one batch", async () => {
    vi.useFakeTimers();
    let now = 1_000;
    const batches: string[][] = [];
    const health = new HookRecordingHealth(
      gateway,
      async () => { throw new Error("single write should not be called when recordBatch is set"); },
      {
        maxBatchSize: DEFAULT_BATCH_SIZE,
        flushIntervalMs: DEFAULT_FLUSH_INTERVAL_MS,
        now: () => now,
        recordBatch: async events => {
          batches.push(events.map(ev => (ev as { invocationId: string }).invocationId));
        },
      },
    );
    health.ready();

    for (let i = 0; i < 5; i++) {
      health.enqueue(makeEvent(`t_${i}`, laneA));
    }
    expect(health.buffered().events).toBe(5);

    // At +300ms (still inside 750ms window): nothing flushed yet.
    now += 300;
    await vi.advanceTimersByTimeAsync(300);
    expect(batches).toEqual([]);
    expect(health.buffered().events).toBe(5);

    // At +750ms: entire 5-event lane batch flushes in ONE call.
    now += 450;
    await vi.advanceTimersByTimeAsync(450);
    expect(batches).toEqual([["t_0", "t_1", "t_2", "t_3", "t_4"]]);
    expect(health.buffered()).toEqual({ events: 0, bytes: 0 });
    expect(health.status(laneA)).toMatchObject({ state: "active", error: null });
  });

  it("flushes immediately (0ms wait) when turn_end arrives, coalescing preceding buffered events", async () => {
    vi.useFakeTimers();
    const batches: string[][] = [];
    const health = new HookRecordingHealth(
      gateway,
      async () => {},
      {
        maxBatchSize: 250,
        flushIntervalMs: 750,
        now: () => 1_000,
        recordBatch: async events => {
          batches.push(events.map(ev => (ev as { invocationId: string }).invocationId));
        },
      },
    );
    health.ready();

    health.enqueue(makeEvent("a_1", laneA, "text"));
    health.enqueue(makeEvent("a_2", laneA, "text"));
    await vi.advanceTimersByTimeAsync(10);
    expect(batches).toEqual([]);

    // turn_end cancels the 750ms coalesce timer and flushes immediately.
    health.enqueue(makeEvent("a_end", laneA, "turn_end"));
    await vi.advanceTimersByTimeAsync(0);
    expect(batches).toEqual([["a_1", "a_2", "a_end"]]);
    expect(health.buffered()).toEqual({ events: 0, bytes: 0 });
  });

  it("flushes immediately when a lane hits maxBatchSize or maxBatchBytes without waiting for flushIntervalMs", async () => {
    vi.useFakeTimers();
    const batches: number[] = [];
    const health = new HookRecordingHealth(
      gateway,
      async () => {},
      {
        maxBatchSize: 250,
        flushIntervalMs: 750,
        now: () => 1_000,
        recordBatch: async events => {
          batches.push(events.length);
        },
      },
    );
    health.ready();

    for (let i = 0; i < 250; i++) {
      health.enqueue(makeEvent(`cap_${i}`, laneA));
    }
    await vi.advanceTimersByTimeAsync(0);
    expect(batches).toEqual([250]);
    expect(health.buffered().events).toBe(0);

    // Byte cap trigger on a smaller batch size budget.
    const byteBatches: number[] = [];
    const sampleSize = Buffer.byteLength(JSON.stringify(makeEvent("b_0", laneB, "text", "X".repeat(500))));
    const healthBytes = new HookRecordingHealth(
      gateway,
      async () => {},
      {
        maxBatchSize: 250,
        maxBatchBytes: sampleSize * 2,
        flushIntervalMs: 750,
        now: () => 1_000,
        recordBatch: async events => {
          byteBatches.push(events.length);
        },
      },
    );
    healthBytes.ready();
    healthBytes.enqueue(makeEvent("b_0", laneB, "text", "X".repeat(500)));
    await vi.advanceTimersByTimeAsync(0);
    expect(byteBatches).toEqual([]);
    healthBytes.enqueue(makeEvent("b_1", laneB, "text", "X".repeat(500)));
    await vi.advanceTimersByTimeAsync(0);
    expect(byteBatches).toEqual([2]);
  });

  it("flushes pending coalesced batches immediately on graceful close before finalizing writer", async () => {
    vi.useFakeTimers();
    const order: string[] = [];
    const health = new HookRecordingHealth(
      gateway,
      async () => {},
      {
        maxBatchSize: 250,
        flushIntervalMs: 750,
        now: () => 1_000,
        recordBatch: async events => {
          order.push(`batch:${events.length}`);
        },
      },
    );
    health.ready();

    health.enqueue(makeEvent("s_1", laneA));
    health.enqueue(makeEvent("s_2", laneA));
    health.enqueue(makeEvent("s_3", laneB));
    expect(order).toEqual([]);

    const closeWriter = vi.fn(async (mode: string) => {
      order.push(`close:${mode}`);
    });
    await health.close(closeWriter);
    expect(order).toEqual(["batch:2", "batch:1", "close:finalize"]);
    expect(health.buffered()).toEqual({ events: 0, bytes: 0 });
  });

  it("handles 20 concurrent lanes x 30 events (600 events) through AgentEventHook.handleBatch with zero hotcache_full and strict FIFO", async () => {
    const dir = createTempDir();
    const logPath = join(dir, "batches.jsonl");
    const hook = createBatchScriptHook(
      dir,
      `
      const fs = require('node:fs');
      const rl = require('node:readline');
      rl.createInterface({ input: process.stdin }).on('line', line => {
        const req = JSON.parse(line);
        if (req.protocol !== '${PROCESSING_BATCH_PROTOCOL}') {
          process.exit(2);
        }
        fs.appendFileSync(${JSON.stringify(logPath)}, JSON.stringify({
          lane: req.events[0].binding.sessionId,
          ids: req.events.map(e => e.invocationId),
        }) + '\\n');
        process.stdout.write(JSON.stringify({
          protocol: req.protocol,
          requestId: req.requestId,
          generation: req.generation,
          result: { action: 'continue', count: req.events.length },
        }) + '\\n');
      });
      `,
    );

    const health = new HookRecordingHealth(
      gateway,
      event => hook.handle(event),
      {
        maxBatchSize: 250,
        flushIntervalMs: 50,
        recordBatch: events => hook.handleBatch(events),
      },
    );
    health.ready();

    // Interleave 20 concurrent agent lanes x 30 events = 600 events in one tight burst.
    const lanes = Array.from({ length: 20 }, (_, i) => ({
      gateway,
      agentId: `a_burst_${i}`,
      sessionId: `s_burst_${i}`,
    }));
    for (let step = 0; step < 30; step++) {
      for (let laneIdx = 0; laneIdx < lanes.length; laneIdx++) {
        const kind = step === 29 ? "turn_end" : "text";
        health.enqueue(makeEvent(`L${laneIdx}_E${step}`, lanes[laneIdx]!, kind));
      }
    }
    await health.drain();

    const committedBatches = readFileSync(logPath, "utf8")
      .trim()
      .split("\n")
      .map(line => JSON.parse(line) as { lane: string; ids: string[] });

    // Coalesced dramatically: 600 events committed in <= 40 batches (not 600 individual RPCs!).
    expect(committedBatches.length).toBeLessThanOrEqual(40);

    // Every single lane received all 30 events in exact FIFO order with zero drops or duplicates.
    const perLane = new Map<string, string[]>();
    for (const batch of committedBatches) {
      const list = perLane.get(batch.lane) ?? [];
      list.push(...batch.ids);
      perLane.set(batch.lane, list);
    }
    expect(perLane.size).toBe(20);
    for (let laneIdx = 0; laneIdx < 20; laneIdx++) {
      const expected = Array.from({ length: 30 }, (_, step) => `L${laneIdx}_E${step}`);
      expect(perLane.get(`s_burst_${laneIdx}`)).toEqual(expected);
      expect(health.status(lanes[laneIdx]!)).toMatchObject({ state: "active", error: null });
    }
    expect(health.buffered()).toEqual({ events: 0, bytes: 0 });
  });

  it("contains batch child crash, respawns worker cleanly, and never replays commit_unknown batch", async () => {
    const stderrSpy = vi.spyOn(process.stderr, "write").mockImplementation(() => true);
    const dir = createTempDir();
    const logPath = join(dir, "crash-batches.jsonl");
    const hook = createBatchScriptHook(
      dir,
      `
      const fs = require('node:fs');
      const rl = require('node:readline');
      rl.createInterface({ input: process.stdin }).on('line', line => {
        const req = JSON.parse(line);
        const ids = req.events.map(e => e.invocationId);
        if (ids.includes('a_crash')) {
          process.exit(1);
        }
        fs.appendFileSync(${JSON.stringify(logPath)}, JSON.stringify({ pid: process.pid, ids }) + '\\n');
        process.stdout.write(JSON.stringify({
          protocol: req.protocol,
          requestId: req.requestId,
          generation: req.generation,
          result: { action: 'continue', count: req.events.length },
        }) + '\\n');
      });
      `,
    );

    const health = new HookRecordingHealth(
      gateway,
      event => hook.handle(event),
      {
        maxBatchSize: 250,
        flushIntervalMs: 25,
        recordBatch: events => hook.handleBatch(events),
      },
    );
    health.ready();

    health.enqueue(makeEvent("a_ok_1", laneA, "turn_end"));
    await health.drain();

    health.enqueue(makeEvent("a_crash", laneA, "turn_end"));
    health.enqueue(makeEvent("b_after_1", laneB, "text"));
    health.enqueue(makeEvent("b_after_2", laneB, "turn_end"));
    await health.drain();

    health.enqueue(makeEvent("a_recovered", laneA, "turn_end"));
    await health.drain();

    const rows = readFileSync(logPath, "utf8")
      .trim()
      .split("\n")
      .map(line => JSON.parse(line) as { pid: number; ids: string[] });
    expect(rows.map(r => r.ids)).toEqual([
      ["a_ok_1"],
      ["b_after_1", "b_after_2"],
      ["a_recovered"],
    ]);
    expect(rows[0]!.pid).not.toBe(rows[1]!.pid);
    expect(rows[1]!.pid).toBe(rows[2]!.pid);
    expect(health.status(laneA)).toMatchObject({ state: "active", error: null });
    expect(health.status(laneB)).toMatchObject({ state: "active", error: null });
    stderrSpy.mockRestore();
  });

  it("PersistentProcessRunner.invokeBatch enforces strict protocol, mixed-lane rejection, and count verification", async () => {
    const dir = createTempDir();
    const scriptPath = join(dir, "bad-count-worker.cjs");
    writeFileSync(
      scriptPath,
      `
      const rl = require('node:readline');
      rl.createInterface({ input: process.stdin }).on('line', line => {
        const req = JSON.parse(line);
        // Deliberately return wrong count (count - 1) so runner must fence!
        process.stdout.write(JSON.stringify({
          protocol: req.protocol,
          requestId: req.requestId,
          generation: req.generation,
          result: { action: 'continue', count: req.events.length - 1 },
        }) + '\\n');
      });
      `,
      "utf8",
    );
    const runner = new PersistentProcessRunner({
      command: [process.execPath, scriptPath],
      generation: "nexus-pact-hook-v1",
      timeoutMs: 3_000,
    });
    runnersToClose.push(runner);

    const makeReq = (id: string, target = laneA, generation = "nexus-pact-hook-v1") => ({
      protocol: "nexus.processing/v1",
      requestId: id,
      invocationId: id,
      generation,
      event: "agent.output",
      binding: { agentId: target.agentId, runtimeId: target.sessionId, sessionId: target.sessionId },
      document: { kind: "text", data: { text: id } },
    });

    // Rejects mixed lanes before writing to child.
    await expect(runner.invokeBatch([makeReq("m1", laneA), makeReq("m2", laneB)])).rejects.toMatchObject({
      code: "invalid_request",
    });
    expect(runner.alive).toBe(true);

    // Rejects wrong generation before writing to child.
    await expect(runner.invokeBatch([makeReq("g1", laneA, "wrong-gen")])).rejects.toMatchObject({
      code: "identity_mismatch",
    });
    expect(runner.alive).toBe(true);

    // Mismatched count in child reply fences the worker with invalid_result.
    await expect(runner.invokeBatch([makeReq("c1"), makeReq("c2")])).rejects.toThrow(ProcessingAdapterError);
    await runner.closed;
    expect(runner.alive).toBe(false);
  });

  const pactPython = process.env.SLICE1_PACT_PYTHON;
  it.skipIf(!pactPython)("end-to-end TS HookRecordingHealth -> AgentEventHook.handleBatch -> real Python hook_runner -> native .pact + rotation -> hook_service", async () => {
    const dir = createTempDir();
    chmodSync(dir, 0o700);
    const root = join(dir, "hooks");
    const repoRoot = resolve(process.cwd(), "..");
    const pythonPath = [
      resolve(process.env.PACT_RECORDER_ROOT || repoRoot, "integrations/pact-recorder/src"),
      join(repoRoot, "sdk/python/src"),
    ].join(":");

    const hook = new AgentEventHook({
      command: [
        pactPython!,
        "-B",
        "-m",
        "nexus_pact_recorder.hook_runner",
        "--root",
        root,
        "--gateway",
        gateway,
        "--generation",
        "nexus-pact-hook-v1",
        "--max-open-lanes",
        "24",
        "--max-segment-bytes",
        "8192",
        "--max-segments",
        "8",
      ],
      generation: "nexus-pact-hook-v1",
      env: { PYTHONPATH: pythonPath },
      timeoutMs: 20_000,
    });
    hooksToClose.push(hook);

    const health = new HookRecordingHealth(
      gateway,
      event => hook.handle(event),
      {
        maxBatchSize: 250,
        flushIntervalMs: 100,
        recordBatch: events => hook.handleBatch(events),
      },
    );
    health.ready();

    // 18 lanes x 8 events = 144 events (including large payloads to trigger real segment rotation on lane 0).
    const lanes = Array.from({ length: 18 }, (_, i) => ({
      gateway,
      agentId: `a_e2e_${i}`,
      sessionId: `s_e2e_${i}`,
    }));
    for (let step = 0; step < 8; step++) {
      for (let laneIdx = 0; laneIdx < lanes.length; laneIdx++) {
        const kind = step === 7 ? "turn_end" : "text";
        const body = laneIdx === 0 ? `lane0-step-${step}-` + "Z".repeat(2500) : `lane${laneIdx}-step-${step}`;
        health.enqueue(makeEvent(`e2e_${laneIdx}_${step}`, lanes[laneIdx]!, kind, body));
      }
    }
    await health.close(mode => hook.close(mode));

    // Verify every single lane via real read-only hook_service subprocess!
    for (let laneIdx = 0; laneIdx < lanes.length; laneIdx++) {
      const binding = lanes[laneIdx]!;
      const req = JSON.stringify({
        version: 1,
        request_id: `read_${laneIdx}`,
        op: "history",
        binding,
        query: { cursor: null, direction: "before", limit: 20 },
      }) + "\n";
      const out = execFileSync(
        pactPython!,
        ["-B", "-m", "nexus_pact_recorder.hook_service", "--root", root, "--read-only"],
        { input: req, encoding: "utf8", env: { PYTHONPATH: pythonPath }, timeout: 15_000 },
      );
      const parsed = JSON.parse(out) as { ok: boolean; result: { records: any[]; nativeVersion: { revision: number; fileIdentity: string } } };
      expect(parsed.ok).toBe(true);
      expect(parsed.result.records).toHaveLength(8);
      // Batched commits: 8 events committed in far fewer native revisions than 8!
      expect(parsed.result.nativeVersion.revision).toBeLessThanOrEqual(4);
      const ids = parsed.result.records.map(r => (r.hook ?? r.record.payload.event).invocationId);
      expect(ids).toEqual(Array.from({ length: 8 }, (_, step) => `e2e_${laneIdx}_${step}`));
    }
  }, 30_000);

  it.skipIf(!pactPython)("production-path freshness survives tombstone rollover live and across reopen with fixed generation", async () => {
    const dir = createTempDir();
    chmodSync(dir, 0o700);
    const root = join(dir, "hooks");
    const repoRoot = resolve(process.cwd(), "..");
    const pythonPath = [
      resolve(process.env.PACT_RECORDER_ROOT || repoRoot, "integrations/pact-recorder/src"),
      join(repoRoot, "sdk/python/src"),
    ].join(":");

    // Tiny wrapper that lowers MAX_EVICTED_IDS=2 inside the real hook_runner process so rollover triggers in ms.
    const runnerScript = join(dir, "run_hook_low_cap.py");
    writeFileSync(
      runnerScript,
      [
        "import sys",
        "from nexus_pact_recorder import hook_storage, hook_runner",
        "hook_storage.MAX_EVICTED_IDS = 2",
        "raise SystemExit(hook_runner.main())",
      ].join("\n"),
      "utf8",
    );

    const makeHook = () => {
      const h = new AgentEventHook({
        command: [
          pactPython!, "-B", runnerScript,
          "--root", root, "--gateway", gateway,
          "--generation", "nexus-pact-hook-v1",
          "--max-segment-bytes", "4096",
          "--max-segments", "2",
        ],
        generation: "nexus-pact-hook-v1",
        env: { PYTHONPATH: pythonPath },
        timeoutMs: 20_000,
      });
      hooksToClose.push(h);
      return h;
    };

    const bigBody = (tag: string) =>
      Array.from({ length: 120 }, (_, k) => createHash("sha256").update(`${tag}-${k}`).digest("hex")).join("");

    // Phase 1: Live production HookRecordingHealth (fixed generation='nexus-pact-hook-v1') drives past rollover cap.
    const hook1 = makeHook();
    const health1 = new HookRecordingHealth(
      gateway,
      event => hook1.handle(event),
      {
        maxBatchSize: 250,
        flushIntervalMs: 50,
        recordBatch: (events, checkpoint) =>
          events.length === 1
            ? hook1.handle(events[0], checkpoint !== undefined ? { checkpoint } : undefined)
            : hook1.handleBatch(events, checkpoint !== undefined ? { checkpoint } : undefined),
      },
    );
    health1.ready();

    const firstEvent = makeEvent("prod_roll_0", laneA, "text", bigBody("p0"));
    health1.enqueue(firstEvent);
    await health1.drain();
    for (let i = 1; i <= 6; i++) {
      health1.enqueue(makeEvent(`prod_roll_${i}`, laneA, "text", bigBody(`p${i}`)));
      await health1.drain();
    }

    // Confirm real production write STILL succeeds live after rollover (evicted_truncated=true)!
    health1.enqueue(makeEvent("prod_live_after_rollover", laneA, "turn_end"));
    await health1.drain();
    expect(health1.status(laneA)).toMatchObject({ state: "active", error: null });
    await health1.close(mode => hook1.close(mode));

    // Confirm real hook_service status shows a non-null monotonic {hotcache_epoch, seq} checkpoint!
    const status1Out = execFileSync(
      pactPython!,
      ["-B", "-m", "nexus_pact_recorder.hook_service", "--root", root, "--read-only"],
      {
        input: JSON.stringify({ version: 1, request_id: "st1", op: "status", binding: laneA }) + "\n",
        encoding: "utf8",
        env: { PYTHONPATH: pythonPath },
        timeout: 15_000,
      },
    );
    const status1 = JSON.parse(status1Out) as { ok: boolean; result: { nativeVersion: { revision: number }; receipt: { checkpoint: string } } };
    expect(status1.ok).toBe(true);
    expect(status1.result.nativeVersion.revision).toBe(8);
    expect(JSON.parse(status1.result.receipt.checkpoint)).toMatchObject({
      hotcache_epoch: expect.any(String),
      seq: 8,
    });

    // Phase 2: Reopen a fresh production HookRecordingHealth + fresh hook_runner with the SAME fixed generation!
    const hook2 = makeHook();
    // 2a. Forgotten exact replay with checkpoint=None via raw hook2.handle(firstEvent) MUST FAIL CLOSED!
    await expect(hook2.handle(firstEvent)).rejects.toThrow();

    // 2b. Fresh production event through reopened HookRecordingHealth (same fixed generation) MUST SUCCEED!
    const health2 = new HookRecordingHealth(
      gateway,
      event => hook2.handle(event),
      {
        maxBatchSize: 250,
        flushIntervalMs: 50,
        recordBatch: (events, checkpoint) =>
          events.length === 1
            ? hook2.handle(events[0], checkpoint !== undefined ? { checkpoint } : undefined)
            : hook2.handleBatch(events, checkpoint !== undefined ? { checkpoint } : undefined),
      },
    );
    health2.ready();
    health2.enqueue(makeEvent("prod_reopened_after_rollover", laneA, "turn_end"));
    await health2.drain();
    expect(health2.status(laneA)).toMatchObject({ state: "active", error: null });
    await health2.close(mode => hook2.close(mode));

    const status2Out = execFileSync(
      pactPython!,
      ["-B", "-m", "nexus_pact_recorder.hook_service", "--root", root, "--read-only"],
      {
        input: JSON.stringify({ version: 1, request_id: "st2", op: "status", binding: laneA }) + "\n",
        encoding: "utf8",
        env: { PYTHONPATH: pythonPath },
        timeout: 15_000,
      },
    );
    const status2 = JSON.parse(status2Out) as { ok: boolean; result: { nativeVersion: { revision: number }; receipt: { checkpoint: string } } };
    expect(status2.ok).toBe(true);
    expect(status2.result.nativeVersion.revision).toBe(9);
  }, 30_000);
});
