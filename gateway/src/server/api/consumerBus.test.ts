// @vitest-environment node
import { describe, expect, it, vi } from "vitest";
import { Kind, Tier } from "@shared/types";
import { createGatewayNowStore } from "../now/nowStore.mjs";
import { startStatusPublisher } from "../projection/statusPublisher";
import { GATEWAY_SERVICE_IPC_CALLER, type callDaemonQuery } from "../daemon/ipc";
import { handle, type ApiDeps, type ApiRequest } from "./router";

const caller = { name: "alice", project: "default", kind: Kind.Agent, tier: Tier.Agent, agentId: "a_alice" };
const envelope = { to: "worker", payload: "AP+A", headers: { priority: "urgent", x: "  keep  " }, ttlMs: 30_000 };
const request = (operation: string, body: unknown): ApiRequest => ({
  method: "POST", path: "/api/v1/bus/" + operation, headers: {}, query: {}, caller, body,
});
const fixture = () => {
  const daemonQuery = vi.fn(async () => ({ id: "receipt" }));
  const callRpc = vi.fn(async () => ({ id: "peer-receipt" }));
  const deps = { daemonQuery, peerLinks: () => ({ localNodeName: "here", callRpc }) } as unknown as ApiDeps;
  return { daemonQuery, callRpc, deps };
};

describe("consumer bus", () => {
  it("publishes a bounded local presence snapshot and matching removal without private runtime data", async () => {
    const store = createGatewayNowStore();
    store.upsertIdentity({ agentId: "a_one", name: "one" });
    store.upsertRuntime({ agentId: "a_one", runtimeId: "r_one", sessionId: "s_one",
      mode: "headless", harness: "claude", active: true, presence: "online", cwd: "private" });
    store.markHydrated(true);
    const values: Record<string, unknown>[] = [];
    const query = vi.fn(async (_method: string, body: { payload: string }) => {
      values.push(JSON.parse(Buffer.from(body.payload, "base64").toString("utf8")));
    });
    const stop = startStatusPublisher(store, query as unknown as typeof callDaemonQuery);
    try {
      await vi.waitFor(() => expect(values).toHaveLength(1));
      expect(values[0]).toMatchObject({ agentId: "a_one", name: "one", presence: "online" });
      expect(JSON.stringify(values)).not.toContain("private");
      expect(query).toHaveBeenCalledWith("bus.publishStatus", expect.objectContaining({
        channel: "sys.agent.status", key: "a_one", ttlMs: 60000,
      }), GATEWAY_SERVICE_IPC_CALLER, expect.anything());
      store.removeIdentity("a_one");
      await vi.waitFor(() => expect(values.at(-1)).toEqual({ agentId: "a_one", removed: true }));
    } finally { stop(); }
  });

  it("deduplicates unchanged payloads, skips offline members on TTL renewal, and renews TTL only for live members", async () => {
    vi.useFakeTimers();
    try {
      let nowMs = 1_700_000_000_000;
      const store = createGatewayNowStore();
      store.upsertIdentity({ agentId: "a_live", name: "live" });
      store.upsertRuntime({
        agentId: "a_live",
        runtimeId: "r_live",
        sessionId: "s_live",
        mode: "headless",
        harness: "claude",
        active: true,
        presence: "online",
      });
      store.upsertIdentity({ agentId: "a_off", name: "offline" });
      store.upsertRuntime({
        agentId: "a_off",
        runtimeId: "r_off",
        sessionId: "s_off",
        mode: "headless",
        harness: "claude",
        active: false,
        presence: "offline",
      });
      store.markHydrated(true);

      const published: Array<{ key: string; value: Record<string, unknown> }> = [];
      const query = vi.fn(async (_method: string, body: { key: string; payload: string }) => {
        published.push({
          key: body.key,
          value: JSON.parse(Buffer.from(body.payload, "base64").toString("utf8")),
        });
      });

      const stop = startStatusPublisher(
        store,
        query as unknown as typeof callDaemonQuery,
        { now: () => nowMs, ttlMs: 60_000 },
      );
      try {
        // Initial hydration publishes both a_live and a_off once.
        await Promise.resolve();
        await Promise.resolve();
        expect(published.map((p) => p.key).sort()).toEqual(["a_live", "a_off"]);
        published.length = 0;

        // Re-emitting an identical status delta for a_live or a_off produces ZERO bus.publishStatus calls!
        store.upsertRuntime({
          agentId: "a_live",
          runtimeId: "r_live",
          sessionId: "s_live",
          mode: "headless",
          harness: "claude",
          active: true,
          presence: "online",
        });
        store.upsertRuntime({
          agentId: "a_off",
          runtimeId: "r_off",
          sessionId: "s_off",
          mode: "headless",
          harness: "claude",
          active: false,
          presence: "offline",
        });
        await Promise.resolve();
        await Promise.resolve();
        expect(published).toHaveLength(0);

        // Advance past 30s TTL renewal window: ONLY a_live renews; a_off is NEVER re-published!
        nowMs += 30_000;
        await vi.advanceTimersByTimeAsync(30_000);
        expect(published.map((p) => p.key)).toEqual(["a_live"]);
        published.length = 0;

        // Genuine state change (a_live -> busy) publishes immediately without waiting for TTL.
        nowMs += 1_000;
        store.upsertRuntime({
          agentId: "a_live",
          runtimeId: "r_live",
          sessionId: "s_live",
          mode: "headless",
          harness: "claude",
          active: true,
          presence: "busy",
        });
        await Promise.resolve();
        await Promise.resolve();
        expect(published).toHaveLength(1);
        expect(published[0]).toMatchObject({ key: "a_live", value: { presence: "busy" } });
        published.length = 0;

        // Transition a_live -> offline publishes once, then subsequent 30s ticks produce ZERO publishes!
        nowMs += 1_000;
        store.upsertRuntime({
          agentId: "a_live",
          runtimeId: "r_live",
          sessionId: "s_live",
          mode: "headless",
          harness: "claude",
          active: false,
          presence: "offline",
        });
        await Promise.resolve();
        await Promise.resolve();
        expect(published).toHaveLength(1);
        expect(published[0]).toMatchObject({ key: "a_live", value: { presence: "offline" } });
        published.length = 0;

        nowMs += 60_000;
        await vi.advanceTimersByTimeAsync(60_000);
        expect(published).toHaveLength(0);
      } finally {
        stop();
      }
    } finally {
      vi.useRealTimers();
    }
  });

  it("anchors TTL renewal to send start with safety margin under delayed responses and retries transient failures before expiry", async () => {
    vi.useFakeTimers();
    try {
      let nowMs = 1_700_000_000_000;
      const store = createGatewayNowStore();
      store.upsertIdentity({ agentId: "a_live", name: "live-agent" });
      store.upsertRuntime({
        agentId: "a_live",
        runtimeId: "r_live",
        sessionId: "s_live",
        mode: "headless",
        harness: "claude",
        active: true,
        presence: "online",
      });
      store.markHydrated(true);

      const sendTimes: number[] = [];
      let failOnce = false;
      let delayMs = 400;
      const query = vi.fn(async (_method: string, _params: Record<string, unknown>) => {
        sendTimes.push(nowMs);
        if (failOnce) {
          failOnce = false;
          throw new Error("transient ipc timeout");
        }
        // Simulate delayed IPC response so post-await now() is well after send start.
        if (delayMs > 0) {
          await new Promise<void>((resolve) => {
            setTimeout(() => {
              nowMs += delayMs;
              resolve();
            }, delayMs);
          });
        }
        return { ok: true };
      });

      const stop = startStatusPublisher(store, query as Parameters<typeof startStatusPublisher>[1], {
        now: () => nowMs,
        ttlMs: 60_000,
      });
      try {
        // Initial publish starts at t=0, completes at t=+400ms.
        await Promise.resolve();
        await vi.advanceTimersByTimeAsync(400);
        expect(sendTimes).toHaveLength(1);
        expect(sendTimes[0]).toBe(1_700_000_000_000);

        // Advance to t=30_000ms (29_600ms after response, 30_000ms after send start).
        // Anchoring to send start with 2s safety margin (28_000ms) MUST renew BEFORE 30s
        // instead of skipping and racing 60s expiry!
        delayMs = 0;
        nowMs += 27_600;
        await vi.advanceTimersByTimeAsync(27_600);
        expect(sendTimes).toHaveLength(2);
        expect(sendTimes[1]! - sendTimes[0]!).toBeLessThanOrEqual(28_000);

        // Next renewal fails transiently -> MUST retry with bounded backoff well before 60s expiry!
        failOnce = true;
        nowMs += 28_000;
        await vi.advanceTimersByTimeAsync(28_000);
        expect(sendTimes).toHaveLength(3); // failed attempt at +28s

        // Advance 2_000ms for retry -> succeeds at +30s (still 30s before 60s expiry!).
        nowMs += 2_000;
        await vi.advanceTimersByTimeAsync(2_000);
        expect(sendTimes).toHaveLength(4);
        expect(sendTimes[3]! - sendTimes[1]!).toBeLessThan(35_000);
      } finally {
        stop();
      }
    } finally {
      vi.useRealTimers();
    }
  });

  it("bounds persistent fast rejection per key without spinning and keeps other live keys renewing cleanly", async () => {
    vi.useFakeTimers();
    try {
      let nowMs = 1_700_000_000_000;
      const store = createGatewayNowStore();
      store.upsertIdentity({ agentId: "a_good", name: "good-agent" });
      store.upsertIdentity({ agentId: "a_bad", name: "bad-agent" });
      store.upsertRuntime({
        agentId: "a_good",
        runtimeId: "r_good",
        sessionId: "s_good",
        mode: "headless",
        harness: "claude",
        active: true,
        presence: "online",
      });
      store.upsertRuntime({
        agentId: "a_bad",
        runtimeId: "r_bad",
        sessionId: "s_bad",
        mode: "headless",
        harness: "claude",
        active: true,
        presence: "online",
      });
      store.markHydrated(true);

      const goodCalls: number[] = [];
      const badCalls: number[] = [];
      let rejectBad = false;
      const query = vi.fn(async (_method: string, params: Record<string, unknown>) => {
        if (params.key === "a_good") {
          goodCalls.push(nowMs);
          return { ok: true };
        }
        if (params.key === "a_bad") {
          badCalls.push(nowMs);
          if (rejectBad) throw new Error("persistent fast rejection");
          return { ok: true };
        }
        return { ok: true };
      });

      const stop = startStatusPublisher(store, query as Parameters<typeof startStatusPublisher>[1], {
        now: () => nowMs,
        ttlMs: 60_000,
      });
      try {
        // Initial publish of both live keys succeeds at t=0.
        await Promise.resolve();
        await Promise.resolve();
        expect(goodCalls).toHaveLength(1);
        expect(badCalls).toHaveLength(1);

        // Now arm persistent immediate rejection on a_bad and advance 60s in 1s steps.
        // At t=28s: a_good renews cleanly, a_bad fails -> backs off 2s -> 4s -> 8s -> 10s (NO 1ms spin!).
        // At t=56s: a_good renews a 2nd time cleanly AND does NOT reset a_bad's backoff!
        rejectBad = true;
        for (let step = 0; step < 60; step += 1) {
          nowMs += 1_000;
          await vi.advanceTimersByTimeAsync(1_000);
        }

        // a_good renewed cleanly at t=28s and t=56s (initial + 2 renewals = 3 calls).
        expect(goodCalls).toHaveLength(3);
        // a_bad had initial (t=0) + failed renewal (t=28s) + bounded retries (t=30, 34, 42, 52 = 6 total),
        // NEVER a 1ms spin (which would have been thousands of calls).
        expect(badCalls.length).toBeGreaterThanOrEqual(4);
        expect(badCalls.length).toBeLessThanOrEqual(7);
        // Verify consecutive failed retry gaps are monotonically backed off (>= 2s, >= 4s, >= 8s, >= 10s).
        const failGaps = badCalls.slice(2).map((t, i) => t - badCalls[i + 1]!);
        expect(failGaps[0]).toBeGreaterThanOrEqual(2_000);
        expect(failGaps[1]).toBeGreaterThanOrEqual(4_000);
        expect(failGaps[2]).toBeGreaterThanOrEqual(8_000);
      } finally {
        stop();
      }
    } finally {
      vi.useRealTimers();
    }
  });

  it("clears expired retryState on reverted live payload without 1ms spin and never drops offline transitions during live backoff", async () => {
    vi.useFakeTimers();
    try {
      let nowMs = 1_700_000_000_000;
      const store = createGatewayNowStore();
      store.upsertIdentity({ agentId: "a_rev", name: "revert-agent" });
      store.upsertIdentity({ agentId: "a_off", name: "offline-agent" });
      store.upsertRuntime({
        agentId: "a_rev",
        runtimeId: "r_rev",
        sessionId: "s_rev",
        mode: "headless",
        harness: "claude",
        active: true,
        presence: "online",
      });
      store.upsertRuntime({
        agentId: "a_off",
        runtimeId: "r_off",
        sessionId: "s_off",
        mode: "headless",
        harness: "claude",
        active: true,
        presence: "online",
      });
      store.markHydrated(true);

      const seen: Array<{ key: string; presence?: string; at: number }> = [];
      let failKeys = new Set<string>();
      const query = vi.fn(async (_method: string, params: Record<string, unknown>) => {
        const key = String(params.key);
        const decoded = JSON.parse(Buffer.from(String(params.payload), "base64").toString("utf8")) as { presence?: string };
        seen.push({ key, presence: decoded.presence, at: nowMs });
        if (failKeys.has(key)) throw new Error("transient failure");
        return { ok: true };
      });

      const stop = startStatusPublisher(store, query as Parameters<typeof startStatusPublisher>[1], {
        now: () => nowMs,
        ttlMs: 60_000,
      });
      try {
        // t=0: both publish online cleanly.
        await Promise.resolve();
        await Promise.resolve();
        expect(seen).toHaveLength(2);
        seen.length = 0;

        // t=100: both transition to busy and fail -> arms per-key live backoff (nextRetryAt = 2100).
        nowMs += 100;
        failKeys = new Set(["a_rev", "a_off"]);
        store.upsertRuntime({
          agentId: "a_rev", runtimeId: "r_rev", sessionId: "s_rev",
          mode: "headless", harness: "claude", active: true, presence: "busy",
        });
        store.upsertRuntime({
          agentId: "a_off", runtimeId: "r_off", sessionId: "s_off",
          mode: "headless", harness: "claude", active: true, presence: "busy",
        });
        await Promise.resolve();
        await Promise.resolve();
        expect(seen.map((s) => `${s.key}:${s.presence}`)).toEqual(["a_rev:busy", "a_off:busy"]);
        seen.length = 0;

        // t=200: a_rev reverts to online (matches lastPublished), a_off transitions to offline!
        nowMs += 100;
        failKeys = new Set();
        store.upsertRuntime({
          agentId: "a_rev", runtimeId: "r_rev", sessionId: "s_rev",
          mode: "headless", harness: "claude", active: true, presence: "online",
        });
        store.upsertRuntime({
          agentId: "a_off", runtimeId: "r_off", sessionId: "s_off",
          mode: "headless", harness: "claude", active: false, presence: "offline",
        });
        await Promise.resolve();
        await Promise.resolve();

        // a_off MUST deliver its offline transition immediately (not dropped by live backoff!).
        expect(seen).toEqual([{ key: "a_off", presence: "offline", at: nowMs }]);
        seen.length = 0;

        // Advance past t=2100 up to t=27_000 -> a_rev clears stale retryState cleanly with ZERO 1ms spin!
        for (let step = 0; step < 26; step += 1) {
          nowMs += 1_000;
          await vi.advanceTimersByTimeAsync(1_000);
        }
        expect(seen).toHaveLength(0);

        // At t=28_200: a_rev renews cleanly once, a_off stays silent.
        nowMs += 2_000;
        await vi.advanceTimersByTimeAsync(2_000);
        expect(seen.map((s) => `${s.key}:${s.presence}`)).toEqual(["a_rev:online"]);
      } finally {
        stop();
      }
    } finally {
      vi.useRealTimers();
    }
  });

  it.each(["register", "receive", "ack", "nack", "create", "subscribe", "dlq"])(
    "passes the authenticated principal to bus.%s", async operation => {
      const { deps, daemonQuery } = fixture();
      const params = { name: "alice" };
      const result = await handle(request(operation, params), deps);
      expect(result.status).toBe(200);
      expect(daemonQuery).toHaveBeenCalledWith("bus." + operation, params, caller);
    },
  );
  it("does not rewrite opaque bytes or headers, including for an explicitly local destination", async () => {
    const { deps, daemonQuery, callRpc } = fixture();
    expect((await handle(request("send", { ...envelope, to: "worker@here" }), deps)).status).toBe(200);
    expect(daemonQuery).toHaveBeenCalledWith("bus.send", envelope, caller);
    expect(callRpc).not.toHaveBeenCalled();
  });
  it("routes by node alone, returns remote admission and never falls back to local delivery", async () => {
    const { deps, daemonQuery, callRpc } = fixture();
    const req = request("send", { ...envelope, to: "worker@away" });
    expect((await handle(req, deps)).body).toEqual({ id: "peer-receipt" });
    expect(callRpc).toHaveBeenCalledWith("away", "bus.send", expect.objectContaining({ body: envelope, from: "alice" }));
    callRpc.mockRejectedValueOnce(new Error("not connected"));
    expect((await handle(req, deps)).status).toBe(503);
    expect(daemonQuery).not.toHaveBeenCalled();
  });
  it("routes channel traffic by node and scopes system status to the authenticated node", async () => {
    const { deps, daemonQuery, callRpc } = fixture();
    const channel = { channel: "shared@away", payload: "AP+A", key: "k" };
    await handle(request("send", channel), deps);
    expect(callRpc).toHaveBeenCalledWith("away", "bus.send", expect.objectContaining({
      body: { ...channel, channel: "shared" },
    }));
    const store = createGatewayNowStore();
    store.upsertIdentity({ agentId: "a_alice", name: "alice" });
    store.markHydrated(true);
    deps.nowStore = store;
    const row = { key: "a_alice", origin: "nexus@other", expiresAt: Date.now() + 1000, sequence: 8 };
    const page = { cursor: 9, deliveries: [row, { ...row, key: "a_private" }, { ...row, expiresAt: 0 }] };
    callRpc.mockResolvedValueOnce(page as unknown as { id: string });
    expect((await handle(request("receive", { channel: "sys.agent.status@away" }), deps)).body).toEqual({
      cursor: 9, deliveries: [{ ...row, origin: "nexus@away" }],
    });
    expect(daemonQuery).not.toHaveBeenCalled();
  });
  it("does not resolve malformed multi-hop addresses or accept producer-supplied origins", async () => {
    const { deps, daemonQuery, callRpc } = fixture();
    for (const body of [{ ...envelope, to: "worker@a@b" }, { ...envelope, origin: "nexus@here" }]) {
      expect((await handle(request("send", body), deps)).status).toBe(400);
    }
    expect(daemonQuery).not.toHaveBeenCalled();
    expect(callRpc).not.toHaveBeenCalled();
  });
});
