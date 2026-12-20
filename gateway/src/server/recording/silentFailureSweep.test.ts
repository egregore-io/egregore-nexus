// @vitest-environment node
import { afterEach, describe, expect, it, vi } from "vitest";
import { HookRecordingHealth } from "./hookService";
import { ProcessingAdapterError } from "../hooks/processingAdapter";
import * as nexusLogsDb from "../logging/nexusLogsDb";

const gateway = "http://127.0.0.1:4321";
const binding = { gateway, agentId: "a_t1691", sessionId: "s_t1691" };

function makeEvent(seq: number) {
  return {
    protocol: "nexus.agent-hook/v1",
    invocationId: `ev_${seq}`,
    binding: {
      agentId: binding.agentId,
      runtimeId: binding.sessionId,
      sessionId: binding.sessionId,
    },
    document: { kind: "text", data: { text: `msg-${seq}` } },
  };
}

afterEach(() => {
  vi.restoreAllMocks();
});

describe("recording silent-failure & degradation surfacing", () => {
  it("emits recording.lag.degraded with needs_attention when lag stays above threshold past duration, then recording.lag.recovered", async () => {
    const logSpy = vi
      .spyOn(nexusLogsDb, "emitGatewayLog")
      .mockImplementation(() => ({}) as ReturnType<typeof nexusLogsDb.emitGatewayLog>);
    const stderrSpy = vi.spyOn(process.stderr, "write").mockImplementation(() => true);
    let nowMs = 1_000;
    let releaseWrites!: () => void;
    const gate = new Promise<void>((resolve) => {
      releaseWrites = resolve;
    });
    const health = new HookRecordingHealth(
      gateway,
      async () => {
        await gate;
      },
      {
        now: () => nowMs,
        lagAlertThreshold: 2,
        lagAlertDurationMs: 60_000,
        lagAlertCooldownMs: 300_000,
      },
    );
    health.ready();

    // Enqueue 3 events while writer is blocked -> lag = 3 > threshold (2), starts lag clock.
    health.enqueue(makeEvent(1));
    health.enqueue(makeEvent(2));
    health.enqueue(makeEvent(3));
    expect(health.checkLagAlert()).toEqual({ lag: 3, degraded: false });
    expect(logSpy.mock.calls.filter(([e]) => e.event === "recording.lag.degraded")).toHaveLength(0);

    // Advance 59s -> still below sustained duration threshold.
    nowMs += 59_000;
    expect(health.checkLagAlert()).toEqual({ lag: 3, degraded: false });
    expect(logSpy.mock.calls.filter(([e]) => e.event === "recording.lag.degraded")).toHaveLength(0);

    // Advance past 60s -> emits recording.lag.degraded with needs_attention: true.
    nowMs += 2_000;
    expect(health.checkLagAlert()).toEqual({ lag: 3, degraded: true });
    const degradedCalls = logSpy.mock.calls.filter(([e]) => e.event === "recording.lag.degraded");
    expect(degradedCalls).toHaveLength(1);
    expect(degradedCalls[0]![0]).toMatchObject({
      level: "error",
      event: "recording.lag.degraded",
      outcome: "fail",
      data: {
        consumer_id: "pact-recorder",
        lag: 3,
        threshold: 2,
        needs_attention: true,
      },
    });
    expect(stderrSpy).toHaveBeenCalledWith(expect.stringContaining("reason=sustained_lag"));

    // Within cooldown, no duplicate degraded log.
    nowMs += 10_000;
    expect(health.checkLagAlert()).toEqual({ lag: 3, degraded: true });
    expect(logSpy.mock.calls.filter(([e]) => e.event === "recording.lag.degraded")).toHaveLength(1);

    // Release writer and drain -> emits recording.lag.recovered.
    releaseWrites();
    await health.drain();
    expect(health.checkLagAlert()).toEqual({ lag: 0, degraded: false });
    const recoveredCalls = logSpy.mock.calls.filter(([e]) => e.event === "recording.lag.recovered");
    expect(recoveredCalls).toHaveLength(1);
    await health.close(async () => {});
  });

  it("marks recording.poison.quarantined with needs_attention: true", async () => {
    const logSpy = vi
      .spyOn(nexusLogsDb, "emitGatewayLog")
      .mockImplementation(() => ({}) as ReturnType<typeof nexusLogsDb.emitGatewayLog>);
    vi.spyOn(process.stderr, "write").mockImplementation(() => true);
    const health = new HookRecordingHealth(
      gateway,
      async () => {
        throw new ProcessingAdapterError("invalid_request", "invalid_request");
      },
      {
        maxInvalidEventAttempts: 2,
      },
    );
    health.ready();

    const poison = makeEvent(99);
    await expect(health.handle(poison)).rejects.toThrow();
    // Second attempt hits maxInvalidEventAttempts and quarantines.
    await expect(health.handle(poison)).resolves.toBeUndefined();

    const quarantineCalls = logSpy.mock.calls.filter(([e]) => e.event === "recording.poison.quarantined");
    expect(quarantineCalls).toHaveLength(1);
    expect(quarantineCalls[0]![0]).toMatchObject({
      level: "error",
      event: "recording.poison.quarantined",
      outcome: "fail",
      data: {
        needs_attention: true,
        attempts: 2,
      },
    });
    await health.close(async () => {});
  });

  it("logs recording.observer.failed when onCommitted throws without failing the commit", async () => {
    const logSpy = vi
      .spyOn(nexusLogsDb, "emitGatewayLog")
      .mockImplementation(() => ({}) as ReturnType<typeof nexusLogsDb.emitGatewayLog>);
    const health = new HookRecordingHealth(
      gateway,
      async () => {},
      {
        onCommitted: () => {
          throw new Error("observer boom");
        },
      },
    );
    health.ready();

    await expect(health.handle(makeEvent(7))).resolves.toBeUndefined();
    const obsCalls = logSpy.mock.calls.filter(([e]) => e.event === "recording.observer.failed");
    expect(obsCalls).toHaveLength(1);
    expect(obsCalls[0]![0]).toMatchObject({
      level: "warn",
      event: "recording.observer.failed",
      outcome: "fail",
      agent: binding.agentId,
      session_id: binding.sessionId,
    });
    await health.close(async () => {});
  });
});
