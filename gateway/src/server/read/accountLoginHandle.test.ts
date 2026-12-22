import { describe, expect, it } from "vitest";
import { createClient } from "@libsql/client";
import { canonicalRuntimes } from "./canonical";
import { bootstrapGatewayCutoverTestDb, seedSharedIdentity, seedSharedRuntime } from "./tests/sharedViewTestSchema";
import { createGatewayNowStore } from "../now/nowStore.mjs";
import { createRuntimeSnapshotSource } from "../agui/runtimeSnapshots";
import { GatewayChangeBus } from "../store/changeBus";

describe("runtime.accountLoginHandle (observed-only, fleet + runtime.snapshot)", () => {
  it("surfaces observed accountLoginHandle on fleet runtime rows, preserves mismatches, and omits on unknown/stopped/stale without falling back to accountRef", async () => {
    const db = createClient({ url: ":memory:" });
    await bootstrapGatewayCutoverTestDb(db);

    await seedSharedIdentity(db, { agentId: "a_agy", name: "rover", harness: "agy" });
    await seedSharedIdentity(db, { agentId: "a_unknown", name: "vector", harness: "agy" });
    await seedSharedIdentity(db, { agentId: "a_stopped", name: "kernel", harness: "agy" });
    await seedSharedIdentity(db, { agentId: "a_stale", name: "runner", harness: "agy" });

    // Mismatch case: bound accountRef is work, observed login is personal — must preserve observed login.
    await seedSharedRuntime(db, {
      runtimeId: "rt_mismatch",
      agentId: "a_agy",
      harness: "agy",
      status: "online",
      startedAt: 1000,
      updatedAt: 2000,
      accountRef: "acc_work",
      accountLoginHandle: "operator@example.com",
    });

    // Unknown observed login: accountRef is set, accountLoginHandle is null — must NOT fall back to accountRef.
    await seedSharedRuntime(db, {
      runtimeId: "rt_unknown",
      agentId: "a_unknown",
      harness: "agy",
      status: "online",
      startedAt: 1000,
      updatedAt: 2000,
      accountRef: "acc_work",
      accountLoginHandle: null,
    });

    // Stopped runtime: must omit accountLoginHandle even if a stale column value exists.
    await seedSharedRuntime(db, {
      runtimeId: "rt_stopped",
      agentId: "a_stopped",
      harness: "agy",
      status: "stopped",
      startedAt: 1000,
      updatedAt: 2000,
      accountRef: "acc_work",
      accountLoginHandle: "operator@example.com",
    });

    // Stale runtime: must omit accountLoginHandle.
    await seedSharedRuntime(db, {
      runtimeId: "rt_stale",
      agentId: "a_stale",
      harness: "agy",
      status: "stale",
      startedAt: 1000,
      updatedAt: 2000,
      accountRef: "acc_work",
      accountLoginHandle: "operator@example.com",
    });

    const rows = await canonicalRuntimes(db, { includeStopped: true });
    const byId = new Map(rows.map((r) => [r.runtimeId, r]));

    expect(byId.get("rt_mismatch")?.accountLoginHandle).toBe("operator@example.com");
    expect(byId.get("rt_unknown")?.accountLoginHandle).toBeUndefined();
    expect(byId.get("rt_stopped")?.accountLoginHandle).toBeUndefined();
    expect(byId.get("rt_stale")?.accountLoginHandle).toBeUndefined();
  });

  it("propagates accountLoginHandle through GatewayNowStore and clears it on stop or offline/stale presence", () => {
    const store = createGatewayNowStore();
    store.upsertIdentity({ agentId: "a_1", name: "rover" }, 1000, false);
    store.upsertRuntime(
      {
        runtimeId: "rt_1",
        agentId: "a_1",
        harness: "agy",
        presence: "online",
        active: true,
        startedAt: 1000,
        updatedAt: 1000,
        accountLoginHandle: "operator@example.com",
      },
      1000,
      false,
    );

    expect(store.getRuntimes({ includeStopped: true })[0]?.accountLoginHandle).toBe(
      "operator@example.com",
    );

    // Explicit null clears it.
    store.upsertRuntime(
      {
        runtimeId: "rt_1",
        agentId: "a_1",
        harness: "agy",
        presence: "online",
        active: true,
        startedAt: 1000,
        updatedAt: 1100,
        accountLoginHandle: null,
      },
      1100,
      false,
    );
    expect(store.getRuntimes({ includeStopped: true })[0]?.accountLoginHandle).toBeUndefined();

    // Restore then stop -> cleared.
    store.upsertRuntime(
      {
        runtimeId: "rt_1",
        agentId: "a_1",
        harness: "agy",
        presence: "online",
        active: true,
        startedAt: 1000,
        updatedAt: 1200,
        accountLoginHandle: "hello@egregorelabs.io",
      },
      1200,
      false,
    );
    expect(store.getRuntimes({ includeStopped: true })[0]?.accountLoginHandle).toBe(
      "hello@egregorelabs.io",
    );

    store.stopRuntime({ runtimeId: "rt_1" }, 1300, false);
    expect(store.getRuntimes({ includeStopped: true })[0]?.accountLoginHandle).toBeUndefined();
  });

  it("includes accountLoginHandle on runtime.snapshot frames for active runtimes and strips it for stopped runtimes", async () => {
    const bus = new GatewayChangeBus();
    const source = createRuntimeSnapshotSource({
      changeBus: bus,
      fetchHandler: async () =>
        new Response(
          JSON.stringify({
            agentId: "a_1",
            runtimes: [
              {
                runtimeId: "rt_live",
                agentId: "a_1",
                harness: "agy",
                presence: "online",
                active: true,
                startedAt: 1000,
                accountLoginHandle: "operator@example.com",
              },
              {
                runtimeId: "rt_dead",
                agentId: "a_1",
                harness: "agy",
                presence: "offline",
                active: false,
                startedAt: 500,
                stoppedAt: 900,
                accountLoginHandle: "stale@example.com",
              },
            ],
          }),
          { status: 200, headers: { "content-type": "application/json" } },
        ),
    });

    const frames: Array<Record<string, unknown>> = [];
    const sub = source.subscribe(
      new Request("http://127.0.0.1/api/v1/agents/a_1/runtimes"),
      "sub-t1927",
      "a_1",
      (frame) => {
        frames.push(frame as unknown as Record<string, unknown>);
      },
    );
    await sub.ready;
    sub.close();
    source.close();

    expect(frames).toHaveLength(1);
    const snap = frames[0] as { t: string; runtimes: Array<Record<string, unknown>> };
    expect(snap.t).toBe("runtime.snapshot");
    expect(snap.runtimes[0]?.accountLoginHandle).toBe("operator@example.com");
    expect(snap.runtimes[1]?.accountLoginHandle).toBeUndefined();
  });
});
