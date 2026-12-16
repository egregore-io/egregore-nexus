// @vitest-environment node
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import { AgentEventHook } from "../hooks/agentEventHook";
import { PersistentProcessRunner } from "../hooks/persistentProcessRunner";
import { ProcessingAdapterError } from "../hooks/processingAdapter";
import { RecordingError } from "./config";
import { HookRecordingHealth } from "./hookService";

const gateway = "http://127.0.0.1:4321";
const laneA = { gateway, agentId: "a_lane_a", sessionId: "s_lane_a" };
const laneB = { gateway, agentId: "a_lane_b", sessionId: "s_lane_b" };
const laneC = { gateway, agentId: "a_lane_c", sessionId: "s_lane_c" };
const SENTINEL = "SENTINEL_SECRET_BODY_991122";

function makeEvent(
  invocationId: string,
  target = laneA,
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
    document: { kind: "text", data: { text } },
  };
}

function deferred() {
  let resolve!: () => void;
  let reject!: (error: Error) => void;
  const promise = new Promise<void>((yes, no) => {
    resolve = yes;
    reject = no;
  });
  return { promise, resolve, reject };
}

const tempDirs: string[] = [];
const hooksToClose: AgentEventHook[] = [];

function createTempDir(): string {
  const dir = mkdtempSync(join(tmpdir(), "nexus-hook-resilience-"));
  tempDirs.push(dir);
  return dir;
}

function createScriptHook(
  dir: string,
  scriptSource: string,
  timeoutMs = 5_000,
): AgentEventHook {
  const scriptPath = join(dir, "worker.cjs");
  writeFileSync(scriptPath, scriptSource, "utf8");
  const hook = new AgentEventHook({
    command: [process.execPath, scriptPath],
    generation: "nexus-pact-hook-v1",
    timeoutMs,
  });
  hooksToClose.push(hook);
  return hook;
}

function readJsonl(filePath: string): Array<{ pid: number; invocationId: string; sessionId: string; text: string }> {
  try {
    return readFileSync(filePath, "utf8")
      .split("\n")
      .filter(Boolean)
      .map(line => JSON.parse(line));
  } catch {
    return [];
  }
}

function captureStderr() {
  const lines: string[] = [];
  const spy = vi.spyOn(process.stderr, "write").mockImplementation(((chunk: unknown) => {
    lines.push(String(chunk));
    return true;
  }) as typeof process.stderr.write);
  return {
    lines,
    restore: () => spy.mockRestore(),
  };
}

afterEach(async () => {
  await Promise.allSettled(hooksToClose.splice(0).map(hook => hook.close()));
  for (const dir of tempDirs.splice(0)) {
    rmSync(dir, { recursive: true, force: true });
  }
  vi.restoreAllMocks();
});

describe("Phase A recording hook resilience and secret-free diagnostics", () => {
  it("contains a pre-admission malformed event to Lane A while Lane B keeps recording and Lane A recovers", async () => {
    const stderr = captureStderr();
    const recorded: string[] = [];
    const health = new HookRecordingHealth(gateway, async raw => {
      recorded.push((raw as { invocationId: string }).invocationId);
    });
    health.ready();

    health.enqueue(makeEvent("a_1", laneA));
    health.enqueue(makeEvent("b_1", laneB));
    await health.drain();
    expect(health.status(laneA)).toMatchObject({ state: "active", error: null });
    expect(health.status(laneB)).toMatchObject({ state: "active", error: null });

    const malformed = {
      ...makeEvent("a_bad", laneA),
      document: { kind: "plan", data: {} },
    };
    expect(() => health.enqueue(malformed)).toThrow();

    expect(health.status(laneA)).toMatchObject({
      state: "retryable",
      error: "recording_hook_invalid_event",
    });
    expect(health.status(laneB)).toMatchObject({ state: "active", error: null });

    health.enqueue(makeEvent("b_2", laneB));
    await health.drain();
    expect(health.status(laneB)).toMatchObject({ state: "active", error: null });
    expect(health.status(laneA)).toMatchObject({
      state: "retryable",
      error: "recording_hook_invalid_event",
    });

    health.enqueue(makeEvent("a_2", laneA));
    await health.drain();
    expect(health.status(laneA)).toMatchObject({ state: "active", error: null });
    expect(recorded).toEqual(["a_1", "b_1", "b_2", "a_2"]);
    expect(stderr.lines.join("")).toContain(
      "reason=invalid_event disposition=rejected_before_commit kind=plan session=s_lane_a agent=a_lane_a",
    );
  });

  it("contains a writer failure on Lane A, never replays it, keeps Lane B recording, and restores Lane A", async () => {
    const stderr = captureStderr();
    const observed: string[] = [];
    const health = new HookRecordingHealth(gateway, async raw => {
      const id = (raw as { invocationId: string }).invocationId;
      observed.push(id);
      if (id === "a_fail") throw new ProcessingAdapterError("invalid_result", "invalid_result");
    });
    health.ready();

    health.enqueue(makeEvent("a_fail", laneA));
    health.enqueue(makeEvent("b_ok", laneB));
    health.enqueue(makeEvent("a_recover", laneA));
    await health.drain();

    expect(observed).toEqual(["a_fail", "b_ok", "a_recover"]);
    expect(health.buffered()).toEqual({ events: 0, bytes: 0 });
    expect(health.status(laneA)).toMatchObject({ state: "active", error: null });
    expect(health.status(laneB)).toMatchObject({ state: "active", error: null });
    expect(stderr.lines.join("")).toContain(
      "reason=invalid_result disposition=commit_unknown kind=text session=s_lane_a agent=a_lane_a",
    );
  });

  it("respawns a crashing child automatically without Gateway restart while Lane B keeps recording and Lane A recovers", async () => {
    const stderr = captureStderr();
    const dir = createTempDir();
    const logPath = join(dir, "committed.jsonl");
    const hook = createScriptHook(
      dir,
      `
      const fs = require('node:fs');
      const rl = require('node:readline');
      rl.createInterface({ input: process.stdin }).on('line', line => {
        const req = JSON.parse(line);
        if (req.invocationId === 'a_crash') {
          process.stderr.write('crash detail ${SENTINEL}\\n');
          process.exit(1);
        }
        fs.appendFileSync(${JSON.stringify(logPath)}, JSON.stringify({
          pid: process.pid,
          invocationId: req.invocationId,
          sessionId: req.binding.sessionId,
          text: req.document.data.text,
        }) + '\\n');
        process.stdout.write(JSON.stringify({
          protocol: req.protocol,
          requestId: req.requestId,
          invocationId: req.invocationId,
          generation: req.generation,
          result: { action: 'continue' },
        }) + '\\n');
      });
      `,
    );

    const health = new HookRecordingHealth(gateway, event => hook.handle(event));
    health.ready();

    health.enqueue(makeEvent("a_before", laneA));
    await health.drain();
    health.enqueue(makeEvent("a_crash", laneA));
    health.enqueue(makeEvent("b_after_crash", laneB));
    health.enqueue(makeEvent("a_after_crash", laneA));
    await health.drain();

    const committed = readJsonl(logPath);
    expect(committed.map(entry => entry.invocationId)).toEqual([
      "a_before",
      "b_after_crash",
      "a_after_crash",
    ]);
    // Proof the child actually respawned with a fresh PID.
    expect(committed[0]!.pid).not.toBe(committed[1]!.pid);
    expect(committed[1]!.pid).toBe(committed[2]!.pid);
    expect(health.status(laneA)).toMatchObject({ state: "active", error: null });
    expect(health.status(laneB)).toMatchObject({ state: "active", error: null });

    const diag = stderr.lines.join("");
    expect(diag).toContain(
      "reason=child_exit disposition=commit_unknown kind=text session=s_lane_a agent=a_lane_a",
    );
    expect(diag).not.toContain(SENTINEL);
  });

  it("commit_unknown on timeout: never replays an already-committed append, preserves history, and recovers both lanes via respawn", async () => {
    const stderr = captureStderr();
    const dir = createTempDir();
    const logPath = join(dir, "committed-timeout.jsonl");
    const hook = createScriptHook(
      dir,
      `
      const fs = require('node:fs');
      const rl = require('node:readline');
      rl.createInterface({ input: process.stdin }).on('line', line => {
        const req = JSON.parse(line);
        fs.appendFileSync(${JSON.stringify(logPath)}, JSON.stringify({
          pid: process.pid,
          invocationId: req.invocationId,
          sessionId: req.binding.sessionId,
          text: req.document.data.text,
        }) + '\\n');
        if (req.invocationId === 'a_committed_then_timeout') {
          // Commit already succeeded on disk; withhold reply so runner times out and SIGKILLs child.
          return;
        }
        process.stdout.write(JSON.stringify({
          protocol: req.protocol,
          requestId: req.requestId,
          invocationId: req.invocationId,
          generation: req.generation,
          result: { action: 'continue' },
        }) + '\\n');
      });
      `,
      250,
    );

    const health = new HookRecordingHealth(gateway, event => hook.handle(event));
    health.ready();

    health.enqueue(makeEvent("a_history_1", laneA));
    await health.drain();
    health.enqueue(makeEvent("a_committed_then_timeout", laneA));
    health.enqueue(makeEvent("b_after_timeout", laneB));
    health.enqueue(makeEvent("a_after_timeout", laneA));
    await health.drain();

    const committed = readJsonl(logPath);
    // Exact once: existing history intact, timed-out event committed once with ZERO duplicate replay,
    // and subsequent events on both Lane B and Lane A committed on the respawned child.
    expect(committed.map(entry => entry.invocationId)).toEqual([
      "a_history_1",
      "a_committed_then_timeout",
      "b_after_timeout",
      "a_after_timeout",
    ]);
    expect(committed[1]!.pid).not.toBe(committed[2]!.pid);
    expect(health.status(laneA)).toMatchObject({ state: "active", error: null });
    expect(health.status(laneB)).toMatchObject({ state: "active", error: null });
    expect(stderr.lines.join("")).toContain(
      "reason=timeout disposition=commit_unknown kind=text session=s_lane_a agent=a_lane_a",
    );
  });

  it("commit_unknown on child exit/EOF: never replays an already-committed append, preserves history, and recovers both lanes via respawn", async () => {
    const stderr = captureStderr();
    const dir = createTempDir();
    const logPath = join(dir, "committed-eof.jsonl");
    const hook = createScriptHook(
      dir,
      `
      const fs = require('node:fs');
      const rl = require('node:readline');
      rl.createInterface({ input: process.stdin }).on('line', line => {
        const req = JSON.parse(line);
        fs.appendFileSync(${JSON.stringify(logPath)}, JSON.stringify({
          pid: process.pid,
          invocationId: req.invocationId,
          sessionId: req.binding.sessionId,
          text: req.document.data.text,
        }) + '\\n');
        if (req.invocationId === 'a_committed_then_eof') {
          // Commit already succeeded on disk; exit immediately without replying (EOF).
          process.exit(0);
        }
        process.stdout.write(JSON.stringify({
          protocol: req.protocol,
          requestId: req.requestId,
          invocationId: req.invocationId,
          generation: req.generation,
          result: { action: 'continue' },
        }) + '\\n');
      });
      `,
    );

    const health = new HookRecordingHealth(gateway, event => hook.handle(event));
    health.ready();

    health.enqueue(makeEvent("a_history_1", laneA));
    await health.drain();
    health.enqueue(makeEvent("a_committed_then_eof", laneA));
    health.enqueue(makeEvent("b_after_eof", laneB));
    health.enqueue(makeEvent("a_after_eof", laneA));
    await health.drain();

    const committed = readJsonl(logPath);
    expect(committed.map(entry => entry.invocationId)).toEqual([
      "a_history_1",
      "a_committed_then_eof",
      "b_after_eof",
      "a_after_eof",
    ]);
    expect(committed[1]!.pid).not.toBe(committed[2]!.pid);
    expect(health.status(laneA)).toMatchObject({ state: "active", error: null });
    expect(health.status(laneB)).toMatchObject({ state: "active", error: null });
    expect(stderr.lines.join("")).toContain(
      "reason=child_exit disposition=commit_unknown kind=text session=s_lane_a agent=a_lane_a",
    );
  });

  it.each([
    ["invalid_result", "invalid_result", "recording_hook_invalid_result"],
    ["unavailable", "timeout", "recording_hook_timeout"],
    ["unavailable", "writer_unavailable", "recording_hook_writer_unavailable"],
    ["unavailable", "child_exit", "recording_hook_child_exit"],
  ] as const)(
    "R1 (multilane): consecutive %s/%s failures across Lane A and Lane B NEVER mark healthy Lane C unavailable or delay Lane C",
    async (code, reason, expectedError) => {
      const stderr = captureStderr();
      const attempts: string[] = [];
      const health = new HookRecordingHealth(
        gateway,
        async raw => {
          const ev = raw as { invocationId: string; binding: { agentId: string } };
          attempts.push(ev.invocationId);
          if (ev.binding.agentId === laneA.agentId || ev.binding.agentId === laneB.agentId) {
            throw new ProcessingAdapterError(code, reason);
          }
        },
        { outageThreshold: 3, cooldownMs: 5_000, maxCooldownMs: 30_000 },
      );
      health.ready();

      try {
        // 1. Healthy Lane C commits cleanly through the exact same callback.
        health.enqueue(makeEvent("c_healthy_1", laneC));
        await health.drain();
        expect(health.status(laneC)).toMatchObject({ state: "active", error: null });

        // 2. Paul's exact R1 multilane counterexample: A fails, B fails, A fails (plus B fails again).
        health.enqueue(makeEvent("a_fail_1", laneA));
        await health.drain();
        health.enqueue(makeEvent("b_fail_1", laneB));
        await health.drain();
        health.enqueue(makeEvent("a_fail_2", laneA));
        await health.drain();
        health.enqueue(makeEvent("a_fail_3", laneA));
        await health.drain();

        // Lane diversity is NEVER proof of a shared outage: healthy Lane C stays active!
        expect(health.status(laneA)).toMatchObject({ state: "retryable", error: expectedError });
        expect(health.status(laneB)).toMatchObject({ state: "retryable", error: expectedError });
        expect(health.status(laneC)).toMatchObject({ state: "active", error: null });

        // Queue a Lane A event (blocked by Lane A's 5s lane-local cooldown) AHEAD of Lane C.
        // Healthy Lane C must commit immediately with 0 ms delay and zero timers scheduled for C!
        health.enqueue(makeEvent("a_cooling_4", laneA));
        const startedAt = performance.now();
        health.enqueue(makeEvent("c_healthy_2", laneC));
        await vi.waitFor(() => {
          expect(attempts).toContain("c_healthy_2");
        }, { timeout: 500 });
        expect(performance.now() - startedAt).toBeLessThan(500);
        expect(health.status(laneC)).toMatchObject({ state: "active", error: null });
        expect(health.buffered().events).toBe(1); // Only a_cooling_4 remains in Lane A's cooldown.
        expect(stderr.lines).toHaveLength(4);
      } finally {
        await health.close(async () => {}, 10).catch(() => {});
      }
    },
  );

  it("R1: post-write child_exit (missing ACK) across multiple lanes stays lane-local commit_unknown without stalling healthy Lane C", async () => {
    const stderr = captureStderr();
    const dir = createTempDir();
    const logPath = join(dir, "multilane-eof.jsonl");
    const hook = createScriptHook(
      dir,
      `
      const fs = require('node:fs');
      const rl = require('node:readline');
      rl.createInterface({ input: process.stdin }).on('line', line => {
        const req = JSON.parse(line);
        fs.appendFileSync(${JSON.stringify(logPath)}, JSON.stringify({
          pid: process.pid,
          invocationId: req.invocationId,
          sessionId: req.binding.sessionId,
          text: req.document.data.text,
        }) + '\\n');
        if (req.binding.agentId === '${laneA.agentId}' || req.binding.agentId === '${laneB.agentId}') {
          // Work already committed on disk; exit without ACK (ambiguous post-write child_exit).
          process.exit(0);
        }
        process.stdout.write(JSON.stringify({
          protocol: req.protocol,
          requestId: req.requestId,
          invocationId: req.invocationId,
          generation: req.generation,
          result: { action: 'continue' },
        }) + '\\n');
      });
      `,
    );
    const health = new HookRecordingHealth(gateway, event => hook.handle(event), {
      outageThreshold: 3,
      cooldownMs: 5_000,
      maxCooldownMs: 30_000,
    });
    health.ready();

    health.enqueue(makeEvent("c_before", laneC));
    await health.drain();
    expect(health.status(laneC)).toMatchObject({ state: "active", error: null });

    health.enqueue(makeEvent("a_eof_1", laneA));
    health.enqueue(makeEvent("b_eof_1", laneB));
    health.enqueue(makeEvent("a_eof_2", laneA));
    await health.drain();
    health.enqueue(makeEvent("c_after", laneC));
    await health.drain();

    // Healthy Lane C never became unavailable, never waited 5s, and none of A/B were replayed.
    expect(health.status(laneC)).toMatchObject({ state: "active", error: null });
    expect(health.status(laneA)).toMatchObject({ state: "retryable", error: "recording_hook_child_exit" });
    expect(health.status(laneB)).toMatchObject({ state: "retryable", error: "recording_hook_child_exit" });
    const committed = readJsonl(logPath);
    expect(committed.map(entry => entry.invocationId)).toEqual([
      "c_before",
      "a_eof_1",
      "b_eof_1",
      "a_eof_2",
      "c_after",
    ]);
    expect(stderr.lines.filter(line => line.includes("reason=child_exit disposition=commit_unknown"))).toHaveLength(3);
  });

  it("R1: pre-acceptance spawn_failed certifies service-wide outage with monotonic backoff and auto-recovers when healthy", async () => {
    const stderr = captureStderr();
    let spawnBroken = true;
    const attempts: string[] = [];
    const health = new HookRecordingHealth(
      gateway,
      async raw => {
        attempts.push((raw as { invocationId: string }).invocationId);
        if (spawnBroken) {
          throw new ProcessingAdapterError("unavailable", "spawn_failed");
        }
      },
      { outageThreshold: 2, cooldownMs: 30, maxCooldownMs: 80 },
    );
    health.ready();

    health.enqueue(makeEvent("spawn_1", laneA));
    await health.drain();
    expect(health.status(laneA)).toMatchObject({ state: "retryable", error: "recording_hook_spawn_failed" });
    expect(health.status(laneC)).toMatchObject({ state: "waiting", error: null });

    // 2nd consecutive pre-acceptance spawn_failed certifies service-wide outage across ALL lanes.
    health.enqueue(makeEvent("spawn_2", laneA));
    await health.drain();
    expect(health.status(laneA)).toMatchObject({ state: "unavailable", error: "recording_hook_spawn_failed" });
    expect(health.status(laneC)).toMatchObject({ state: "unavailable", error: "recording_hook_spawn_failed" });

    // Probe enqueued during cooldown waits for cooldown, then heals service-wide outage automatically.
    health.enqueue(makeEvent("c_probe_recover", laneC));
    await new Promise(resolve => setTimeout(resolve, 10));
    expect(attempts).toEqual(["spawn_1", "spawn_2"]);
    expect(health.buffered().events).toBe(1);

    spawnBroken = false;
    await health.drain();
    expect(attempts).toEqual(["spawn_1", "spawn_2", "c_probe_recover"]);
    expect(health.status(laneC)).toMatchObject({ state: "active", error: null });
    expect(health.status(laneA)).toMatchObject({ state: "retryable", error: "recording_hook_spawn_failed" });
    expect(stderr.lines.filter(line => line.includes("reason=spawn_failed disposition=rejected_before_commit"))).toHaveLength(2);
  });

  it("M1: bounds per-lane identity retention across 1,025 distinct failing lanes with no unbounded failure set", async () => {
    captureStderr();
    let monotonic = 0;
    const health = new HookRecordingHealth(
      gateway,
      async () => {
        throw new ProcessingAdapterError("unavailable", "writer_unavailable");
      },
      { now: () => monotonic, outageThreshold: 3, cooldownMs: 5_000, maxCooldownMs: 30_000 },
    );
    health.ready();

    for (let i = 0; i < 1025; i++) {
      monotonic += 10_000;
      const target = { gateway, agentId: `a_many_${i}`, sessionId: `s_many_${i}` };
      health.enqueue(makeEvent(`many_${i}`, target));
      await health.drain();
    }

    const internal = health as unknown as Record<string, unknown>;
    expect(internal.failingLanes).toBeUndefined();
    expect((internal.lanes as Map<string, unknown>).size).toBeLessThanOrEqual(512);
    expect((internal.laneBackoff as Map<string, unknown>).size).toBeLessThanOrEqual(512);
    // Still never tripped a global outage from lane-local writer_unavailable!
    expect(health.status(laneC)).toMatchObject({ state: "waiting", error: null });
  });

  it.each([
    ["invalid_request", "invalid_request", "recording_hook_invalid_event"],
    ["invalid_result", "invalid_result", "recording_hook_invalid_result"],
    ["unavailable", "timeout", "recording_hook_timeout"],
    ["unavailable", "writer_unavailable", "recording_hook_writer_unavailable"],
  ] as const)(
    "R1: repeated %s/%s failures on Lane A alone stay lane-local with zero delay or outage on untouched Lane B",
    async (code, reason, expectedError) => {
      const stderr = captureStderr();
      const attempts: string[] = [];
      let failA = true;
      const health = new HookRecordingHealth(
        gateway,
        async raw => {
          const ev = raw as { invocationId: string; binding: { agentId: string } };
          attempts.push(ev.invocationId);
          if (ev.binding.agentId === laneA.agentId && failA) {
            throw new ProcessingAdapterError(code, reason);
          }
        },
        { outageThreshold: 3, cooldownMs: 5_000, maxCooldownMs: 30_000 },
      );
      health.ready();

      try {
        for (let i = 1; i <= 3; i++) {
          health.enqueue(makeEvent(`a_fail_${i}`, laneA));
          await health.drain();
        }

        // Lane A is retryable and in its own per-lane cooldown; untouched Lane B stays waiting (NEVER unavailable).
        expect(health.status(laneA)).toMatchObject({ state: "retryable", error: expectedError });
        expect(health.status(laneB)).toMatchObject({ state: "waiting", error: null });

        // Queue a 4th Lane A event (blocked by Lane A's 5s per-lane cooldown) AHEAD of Lane B events.
        // Lane B must bypass Lane A's cooldown and commit immediately with zero cross-lane stall!
        health.enqueue(makeEvent("a_cooling_4", laneA));
        const startedAt = performance.now();
        health.enqueue(makeEvent("b_immediate_1", laneB));
        health.enqueue(makeEvent("b_immediate_2", laneB));

        await vi.waitFor(() => {
          expect(attempts).toContain("b_immediate_2");
        }, { timeout: 500 });
        const laneBElapsedMs = performance.now() - startedAt;

        expect(laneBElapsedMs).toBeLessThan(500);
        expect(attempts).toEqual([
          "a_fail_1",
          "a_fail_2",
          "a_fail_3",
          "b_immediate_1",
          "b_immediate_2",
        ]);
        expect(health.status(laneB)).toMatchObject({ state: "active", error: null });
        expect(health.status(laneA)).toMatchObject({ state: "retryable", error: expectedError });
        // a_cooling_4 is still retained in buffer waiting for Lane A's per-lane cooldown.
        expect(health.buffered().events).toBe(1);
        expect(stderr.lines).toHaveLength(3);
      } finally {
        failA = false;
        await health.close(async () => {}, 10).catch(() => {});
      }
    },
  );

  it("R1: genuine runner spawn failure certifies a service-wide outage even from a single lane", async () => {
    const stderr = captureStderr();
    const hook = new AgentEventHook({
      command: ["/nonexistent/nexus-missing-hook-runner"],
      generation: "nexus-pact-hook-v1",
    });
    hooksToClose.push(hook);
    const health = new HookRecordingHealth(gateway, event => hook.handle(event), {
      outageThreshold: 2,
      cooldownMs: 50,
      maxCooldownMs: 100,
    });
    health.ready();

    health.enqueue(makeEvent("spawn_fail_1", laneA));
    await health.drain();
    expect(health.status(laneA)).toMatchObject({
      state: "retryable",
      error: "recording_hook_spawn_failed",
    });
    expect(health.status(laneB)).toMatchObject({ state: "waiting", error: null });

    health.enqueue(makeEvent("spawn_fail_2", laneA));
    await health.drain();
    // Genuine spawn failure is independent of lane payload -> service-wide outage across ALL lanes.
    expect(health.status(laneA)).toMatchObject({
      state: "unavailable",
      error: "recording_hook_spawn_failed",
    });
    expect(health.status(laneB)).toMatchObject({
      state: "unavailable",
      error: "recording_hook_spawn_failed",
    });
    expect(stderr.lines.join("")).toContain(
      "reason=spawn_failed disposition=rejected_before_commit kind=text session=s_lane_a agent=a_lane_a",
    );
  });

  it("R2: backward injected-clock step cannot extend scheduled cooldown past maxCooldownMs and never replays commit_unknown", async () => {
    const stderr = captureStderr();
    let now = 1_000;
    const maximum = 40;
    const attempts: string[] = [];
    const health = new HookRecordingHealth(
      gateway,
      async raw => {
        attempts.push((raw as { invocationId: string }).invocationId);
        throw new ProcessingAdapterError("unavailable", "writer_unavailable");
      },
      { now: () => now, outageThreshold: 1, cooldownMs: 20, maxCooldownMs: maximum },
    );
    health.ready();

    health.enqueue(makeEvent("clock_fail_1", laneA));
    await health.drain();
    expect(attempts).toEqual(["clock_fail_1"]);

    // Simulate a 100 ms backward clock step (Paul's exact R2 counterexample).
    now = 900;
    const requestedDelays: number[] = [];
    const actualSetTimeout = globalThis.setTimeout;
    const timeoutSpy = vi.spyOn(globalThis, "setTimeout").mockImplementation(((
      callback: (...args: any[]) => void,
      delay?: number,
      ...args: any[]
    ) => {
      requestedDelays.push(Number(delay));
      return actualSetTimeout(callback, delay, ...args);
    }) as typeof setTimeout);

    try {
      health.enqueue(makeEvent("clock_probe_2", laneA));
      expect(requestedDelays.length).toBeGreaterThan(0);
      expect(requestedDelays.every(delay => delay >= 1 && delay <= maximum)).toBe(true);
      // clock_fail_1 (commit_unknown) is never replayed.
      expect(attempts).toEqual(["clock_fail_1"]);
    } finally {
      timeoutSpy.mockRestore();
      await health.close(async () => {}, 1).catch(() => {});
    }
    expect(stderr.lines).toHaveLength(1);
  });

  it("R2: default monotonic clock is immune to both backward and forward Date.now() wall-clock jumps", async () => {
    captureStderr();
    const maximum = 60;
    let wallClock = 1_700_000_000_000;
    const dateNowSpy = vi.spyOn(Date, "now").mockImplementation(() => wallClock);
    const attempts: string[] = [];
    const health = new HookRecordingHealth(
      gateway,
      async raw => {
        attempts.push((raw as { invocationId: string }).invocationId);
        throw new ProcessingAdapterError("unavailable", "timeout");
      },
      { outageThreshold: 1, cooldownMs: 40, maxCooldownMs: maximum },
    );
    health.ready();

    const requestedDelays: number[] = [];
    const actualSetTimeout = globalThis.setTimeout;
    const timeoutSpy = vi.spyOn(globalThis, "setTimeout").mockImplementation(((
      callback: (...args: any[]) => void,
      delay?: number,
      ...args: any[]
    ) => {
      requestedDelays.push(Number(delay));
      return actualSetTimeout(callback, delay, ...args);
    }) as typeof setTimeout);

    try {
      health.enqueue(makeEvent("wall_fail_1", laneA));
      await health.drain();

      // Jump wall clock BACKWARD by 10 seconds -> scheduled cooldown must still be <= 40 ms (<= maximum).
      wallClock -= 10_000;
      health.enqueue(makeEvent("wall_probe_2", laneA));
      expect(requestedDelays.length).toBeGreaterThan(0);
      expect(requestedDelays.every(delay => delay >= 1 && delay <= maximum)).toBe(true);
      expect(attempts).toEqual(["wall_fail_1"]);

      // Jump wall clock FORWARD by 60 seconds -> must NOT bypass monotonic cooldown immediately!
      wallClock += 60_000;
      health.enqueue(makeEvent("wall_probe_3", laneA));
      expect(attempts).toEqual(["wall_fail_1"]);
    } finally {
      timeoutSpy.mockRestore();
      dateNowSpy.mockRestore();
      await health.close(async () => {}, 1).catch(() => {});
    }
  });

  it("never leaks SENTINEL_SECRET_BODY_991122 in stderr diagnostics or status responses across rejected bodies and child stderr", async () => {
    const stderr = captureStderr();
    const dir = createTempDir();
    const hook = createScriptHook(
      dir,
      `
      const rl = require('node:readline');
      rl.createInterface({ input: process.stdin }).on('line', () => {
        process.stderr.write('native stderr leak: ${SENTINEL}\\n');
        process.exit(2);
      });
      `,
    );

    const health = new HookRecordingHealth(gateway, event => hook.handle(event));
    health.ready();

    // 1. Pre-admission schema-rejected event carrying sentinel in data.text
    expect(() =>
      health.enqueue({
        ...makeEvent("bad_schema", laneA, SENTINEL),
        document: { kind: "plan", data: { secret: SENTINEL } },
      }),
    ).toThrow();

    // 2. Failing child process carrying sentinel in BOTH event data.text AND child stderr
    health.enqueue(makeEvent("child_fail", laneA, SENTINEL));
    await health.drain();

    // 3. Direct writer exception carrying sentinel in Error.message
    const health2 = new HookRecordingHealth(gateway, async () => {
      throw new Error(`private writer error: ${SENTINEL}`);
    });
    health2.ready();
    health2.enqueue(makeEvent("err_msg", laneB, SENTINEL));
    await health2.drain();

    const allLogs = stderr.lines.join("");
    expect(allLogs).not.toContain(SENTINEL);
    expect(allLogs).toContain(
      "reason=invalid_event disposition=rejected_before_commit kind=plan session=s_lane_a agent=a_lane_a",
    );
    expect(allLogs).toContain(
      "reason=child_exit disposition=commit_unknown kind=text session=s_lane_a agent=a_lane_a",
    );
    expect(allLogs).toContain(
      "reason=recorder_failed disposition=commit_unknown kind=text session=s_lane_b agent=a_lane_b",
    );

    for (const status of [
      health.status(laneA),
      health.status(laneB),
      health2.status(laneA),
      health2.status(laneB),
    ]) {
      expect(JSON.stringify(status)).not.toContain(SENTINEL);
    }
  });

  it("handles hotcache overflow (429) and recovers when the already-admitted entry commits", async () => {
    const stderr = captureStderr();
    const held = deferred();
    const observed: string[] = [];
    const health = new HookRecordingHealth(
      gateway,
      async raw => {
        const id = (raw as { invocationId: string }).invocationId;
        observed.push(id);
        if (id === "a_1") await held.promise;
      },
      { maxEntries: 1 },
    );
    health.ready();

    health.enqueue(makeEvent("a_1", laneA));
    expect(() => health.enqueue(makeEvent("a_overflow", laneA))).toThrow("recording_hotcache_full");
    expect(health.status(laneA)).toMatchObject({
      state: "retryable",
      error: "recording_hotcache_full",
    });
    expect(health.status(laneB)).toMatchObject({ state: "waiting", error: null });

    // The retryable pressure warning clears without replaying the rejection or
    // waiting for a new event. The rejection remains in the diagnostics below.
    held.resolve();
    await health.drain();
    expect(health.status(laneA)).toMatchObject({
      state: "active",
      error: null,
    });
    expect(observed).toEqual(["a_1"]);
    expect(stderr.lines.join("")).toContain(
      "reason=hotcache_full disposition=rejected_before_commit kind=text session=s_lane_a agent=a_lane_a",
    );
  });

  it("fences and halts immediately when recording root ownership is lost", async () => {
    const stderr = captureStderr();
    const write = vi.fn(async () => {
      throw new RecordingError("recording_root_owner_lost");
    });
    const health = new HookRecordingHealth(gateway, write);
    health.ready();

    health.enqueue(makeEvent("a_1", laneA));
    health.enqueue(makeEvent("b_2", laneB));
    await expect(health.drain()).rejects.toThrow("recording_hotcache_unflushed");

    expect(write).toHaveBeenCalledTimes(1);
    expect(health.status(laneA)).toMatchObject({
      state: "unavailable",
      error: "agent_hook_owner_lost",
    });
    expect(health.status(laneB)).toMatchObject({
      state: "unavailable",
      error: "agent_hook_owner_lost",
    });
    expect(stderr.lines.join("")).toContain(
      "reason=owner_lost disposition=rejected_before_commit kind=text session=s_lane_a agent=a_lane_a",
    );
  });

  it("classifies timeout vs child_exit on PersistentProcessRunner without changing timeoutMs default", async () => {
    const dir = createTempDir();
    const hangScript = join(dir, "hang.cjs");
    writeFileSync(hangScript, "process.stdin.resume(); setInterval(() => {}, 1000);", "utf8");
    const timeoutRunner = new PersistentProcessRunner({
      command: [process.execPath, hangScript],
      generation: "gen_1",
      timeoutMs: 60,
    });
    const req = {
      protocol: "nexus.processing/v1",
      requestId: "r_1",
      invocationId: "i_1",
      generation: "gen_1",
      event: "agent.output",
      binding: { agentId: "a_1", runtimeId: "s_1", sessionId: "s_1" },
      document: { kind: "text", data: { text: "hello" } },
    };
    await expect(timeoutRunner.invoke(req)).rejects.toMatchObject({
      code: "unavailable",
      reason: "timeout",
    });
    await timeoutRunner.closed;
    expect(timeoutRunner.alive).toBe(false);

    const crashScript = join(dir, "crash.cjs");
    writeFileSync(crashScript, "process.stdin.once('data', () => process.exit(1));", "utf8");
    const crashRunner = new PersistentProcessRunner({
      command: [process.execPath, crashScript],
      generation: "gen_1",
    });
    await expect(crashRunner.invoke(req)).rejects.toMatchObject({
      code: "unavailable",
      reason: "child_exit",
    });
    await crashRunner.closed;
    expect(crashRunner.alive).toBe(false);
  });

  it("backs off exponentially on a failing lane when a post-cooldown probe fails again, then recovers when writer heals", async () => {
    const stderr = captureStderr();
    let failCount = 4;
    const attempts: string[] = [];
    const health = new HookRecordingHealth(
      gateway,
      async raw => {
        attempts.push((raw as { invocationId: string }).invocationId);
        if (failCount > 0) {
          failCount--;
          throw new ProcessingAdapterError("unavailable", "timeout");
        }
      },
      { outageThreshold: 3, cooldownMs: 25, maxCooldownMs: 60 },
    );
    health.ready();

    // 3 failures on Lane A enter lane-local backoff (25 ms); 4th probe fails and backs off (50 ms); 5th succeeds.
    for (let i = 1; i <= 5; i++) {
      health.enqueue(makeEvent(`backoff_${i}`, laneA));
    }
    await health.drain();

    expect(attempts).toEqual(["backoff_1", "backoff_2", "backoff_3", "backoff_4", "backoff_5"]);
    expect(health.buffered()).toEqual({ events: 0, bytes: 0 });
    expect(health.status(laneA)).toMatchObject({ state: "active", error: null });
    expect(health.status(laneB)).toMatchObject({ state: "waiting", error: null });
    expect(stderr.lines.filter(line => line.includes("reason=timeout disposition=commit_unknown"))).toHaveLength(4);
  });

  it("interleaves multi-lane HookRecordingHealth bursts fairly while preserving strict per-lane FIFO", async () => {
    const firstWrite = deferred();
    const observed: string[] = [];
    const health = new HookRecordingHealth(gateway, async raw => {
      const id = (raw as { invocationId: string }).invocationId;
      observed.push(id);
      if (id === "a_1") await firstWrite.promise;
    });
    health.ready();

    health.enqueue(makeEvent("a_1", laneA));
    await vi.waitFor(() => expect(observed).toEqual(["a_1"]));

    for (let i = 2; i <= 10; i++) health.enqueue(makeEvent(`a_${i}`, laneA));
    for (let i = 1; i <= 3; i++) health.enqueue(makeEvent(`b_${i}`, laneB));
    for (let i = 1; i <= 2; i++) health.enqueue(makeEvent(`c_${i}`, laneC));

    firstWrite.resolve();
    await health.drain();

    expect(observed).toEqual([
      "a_1", "b_1", "c_1",
      "a_2", "b_2", "c_2",
      "a_3", "b_3",
      "a_4", "a_5", "a_6", "a_7", "a_8", "a_9", "a_10",
    ]);
    expect(health.status(laneA)).toMatchObject({ state: "active", error: null });
    expect(health.status(laneB)).toMatchObject({ state: "active", error: null });
    expect(health.status(laneC)).toMatchObject({ state: "active", error: null });
  });

  it("round-robins healthy Lanes B and C with 0 ms delay while Lane A is in cooldown and resumes Lane A in FIFO order with no replay", async () => {
    const stderr = captureStderr();
    let failLaneA = true;
    const observed: string[] = [];
    const health = new HookRecordingHealth(
      gateway,
      async raw => {
        const ev = raw as { invocationId: string; binding: { agentId: string } };
        observed.push(ev.invocationId);
        if (ev.binding.agentId === laneA.agentId && failLaneA) {
          throw new ProcessingAdapterError("unavailable", "timeout");
        }
      },
      { outageThreshold: 2, cooldownMs: 120, maxCooldownMs: 240 },
    );
    health.ready();

    // Two consecutive timeouts put Lane A into its 120 ms per-lane cooldown (no replay).
    health.enqueue(makeEvent("a_fail_1", laneA));
    health.enqueue(makeEvent("a_fail_2", laneA));
    await health.drain();
    expect(observed).toEqual(["a_fail_1", "a_fail_2"]);
    expect(health.status(laneA)).toMatchObject({ state: "retryable", error: "recording_hook_timeout" });

    // Enqueue queued Lane A recovery items AHEAD of bursts on Lanes B and C.
    failLaneA = false;
    const startedAt = performance.now();
    health.enqueue(makeEvent("a_recover_1", laneA));
    health.enqueue(makeEvent("a_recover_2", laneA));
    health.enqueue(makeEvent("b_1", laneB));
    health.enqueue(makeEvent("b_2", laneB));
    health.enqueue(makeEvent("b_3", laneB));
    health.enqueue(makeEvent("c_1", laneC));
    health.enqueue(makeEvent("c_2", laneC));

    // Lanes B and C must bypass Lane A's cooldown immediately and round-robin fairly.
    await vi.waitFor(() => {
      expect(observed).toEqual(["a_fail_1", "a_fail_2", "b_1", "c_1", "b_2", "c_2", "b_3"]);
    }, { interval: 5, timeout: 100 });
    expect(performance.now() - startedAt).toBeLessThan(100);
    expect(health.buffered().events).toBe(2); // Only Lane A's cooling-down entries remain queued.

    // After Lane A's cooldown expires, Lane A drains in strict FIFO order without replaying a_fail_1/2.
    await health.drain();
    expect(observed).toEqual([
      "a_fail_1", "a_fail_2",
      "b_1", "c_1", "b_2", "c_2", "b_3",
      "a_recover_1", "a_recover_2",
    ]);
    expect(health.status(laneA)).toMatchObject({ state: "active", error: null });
    expect(health.status(laneB)).toMatchObject({ state: "active", error: null });
    expect(health.status(laneC)).toMatchObject({ state: "active", error: null });
    expect(stderr.lines.filter(line => line.includes("reason=timeout disposition=commit_unknown"))).toHaveLength(2);
  });

  it("T-634: durable hot-cache invalid_event enters per-lane backoff instead of a tight minRetryDelayMs retry storm", async () => {
    const stderr = captureStderr();
    let laneAAttempts = 0;
    let laneBAttempts = 0;
    let rejectLaneA = true;
    const health = new HookRecordingHealth(
      gateway,
      async raw => {
        const ev = raw as { binding: { agentId: string } };
        if (ev.binding.agentId === laneA.agentId) {
          laneAAttempts++;
          if (rejectLaneA) {
            throw new ProcessingAdapterError("invalid_request", "invalid_request");
          }
          return;
        }
        laneBAttempts++;
      },
      {
        durableMode: true,
        minRetryDelayMs: 5,
        outageThreshold: 2,
        cooldownMs: 300,
        maxCooldownMs: 600,
      },
    );
    health.ready();

    try {
      health.enqueue(makeEvent("a_invalid_durable", laneA));

      // Wait until the threshold (2 attempts) is reached and Lane A enters its 300ms cooldown.
      await vi.waitFor(() => {
        expect(laneAAttempts).toBeGreaterThanOrEqual(2);
      }, { interval: 5, timeout: 500 });

      const attemptsAtCooldownStart = laneAAttempts;
      expect(health.status(laneA)).toMatchObject({
        state: "retryable",
        error: "recording_hook_invalid_event",
      });

      // Sibling Lane B must commit immediately without any shared outage or stall while Lane A cools down.
      health.enqueue(makeEvent("b_healthy_1", laneB));
      await vi.waitFor(() => {
        expect(laneBAttempts).toBe(1);
      }, { interval: 5, timeout: 200 });
      expect(health.status(laneB)).toMatchObject({ state: "active", error: null });

      // Wait 120ms (would be ~24 retries at minRetryDelayMs=5ms without backoff!): attempts MUST stay frozen.
      await new Promise(resolve => setTimeout(resolve, 120));
      expect(laneAAttempts).toBe(attemptsAtCooldownStart);
      expect(stderr.lines.filter(line => line.includes("reason=invalid_event disposition=rejected_before_commit"))).toHaveLength(attemptsAtCooldownStart);

      // Once the condition clears and cooldown elapses, Lane A retries and recovers cleanly.
      rejectLaneA = false;
      await vi.waitFor(() => {
        expect(health.status(laneA)).toMatchObject({ state: "active", error: null });
      }, { interval: 10, timeout: 1_000 });
      expect(laneAAttempts).toBe(attemptsAtCooldownStart + 1);
    } finally {
      rejectLaneA = false;
      await health.close(async () => {}, 50).catch(() => {});
    }
  });

  it("T-1653: quarantines a permanently invalid_request poison event after bounded retries and commits healthy sibling events", async () => {
    const stderr = captureStderr();
    const committed: string[] = [];
    let poisonAttempts = 0;

    const health = new HookRecordingHealth(
      gateway,
      async raw => {
        const id = (raw as { invocationId: string }).invocationId;
        if (id === "a_poison") {
          poisonAttempts++;
          throw new ProcessingAdapterError("invalid_request", "invalid_request");
        }
        committed.push(id);
      },
      {
        durableMode: true,
        outageThreshold: 2,
        cooldownMs: 10,
        maxCooldownMs: 20,
        minRetryDelayMs: 5,
        maxInvalidEventAttempts: 3,
      },
    );
    health.ready();

    try {
      health.enqueue(makeEvent("a_poison", laneA));
      health.enqueue(makeEvent("a_after_poison", laneA));

      await vi.waitFor(() => {
        expect(committed).toContain("a_after_poison");
      }, { interval: 10, timeout: 1_500 });

      expect(poisonAttempts).toBe(3);
      expect(committed).toEqual(["a_after_poison"]);
      expect(health.status(laneA)).toMatchObject({ state: "active", error: null });
      expect(
        stderr.lines.some(line => line.includes("reason=poison_quarantined") && line.includes("invocation=a_poison")),
      ).toBe(true);
    } finally {
      await health.close(async () => {}, 50).catch(() => {});
    }
  });
});
