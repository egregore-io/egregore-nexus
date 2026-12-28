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

    await seedSharedIdentity(db, { agentId: "a_agy", name: "rover" });
    await seedSharedIdentity(db, { agentId: "a_unknown", name: "vector" });
    await seedSharedIdentity(db, { agentId: "a_stopped", name: "kernel" });
    await seedSharedIdentity(db, { agentId: "a_stale", name: "runner" });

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
    expect(snap.runtimes[0]?.accountLoginName).toBe("operator@example.com");
    expect(snap.runtimes[1]?.accountLoginHandle).toBeUndefined();
    expect(snap.runtimes[1]?.accountLoginName).toBeUndefined();
  });

  it("propagates accountLoginName separately from accountLoginHandle (including host-own display text with null handle)", async () => {
    const db = createClient({ url: ":memory:" });
    await bootstrapGatewayCutoverTestDb(db);
    await seedSharedIdentity(db, { agentId: "a_host_own", name: "host-worker" });
    await seedSharedRuntime(db, {
      runtimeId: "rt_host_own",
      agentId: "a_host_own",
      harness: "agy",
      status: "online",
      startedAt: 1000,
      updatedAt: 2000,
      accountLoginHandle: null,
      accountLoginName: "This computer's login",
    });

    const rows = await canonicalRuntimes(db, { includeStopped: true });
    expect(rows[0]?.accountLoginHandle).toBeUndefined();
    expect(rows[0]?.accountLoginName).toBe("This computer's login");

    const store = createGatewayNowStore();
    store.upsertIdentity({ agentId: "a_host_own", name: "host-worker" }, 1000, false);
    store.upsertRuntime(
      {
        runtimeId: "rt_host_own",
        agentId: "a_host_own",
        harness: "agy",
        presence: "online",
        active: true,
        startedAt: 1000,
        updatedAt: 1000,
        accountLoginHandle: null,
        accountLoginName: "This computer's login",
      },
      1000,
      false,
    );
    expect(store.getRuntimes({ includeStopped: true })[0]?.accountLoginHandle).toBeUndefined();
    expect(store.getRuntimes({ includeStopped: true })[0]?.accountLoginName).toBe(
      "This computer's login",
    );

    store.updatePresence({ runtimeId: "rt_host_own", presence: "stale" }, 1100, false);
    expect(store.getRuntimes({ includeStopped: true })[0]?.accountLoginName).toBeUndefined();
  });

  it("reads runtimes cleanly on an older daemon schema lacking account_login_name (mixed rollback)", async () => {
    const db = createClient({ url: ":memory:" });
    await db.executeMultiple(`
      CREATE TABLE core_shared_runtime_status_v1 (
        runtime_id TEXT PRIMARY KEY,
        session_id TEXT,
        agent_id TEXT NOT NULL,
        harness TEXT,
        mode TEXT,
        backend TEXT,
        status TEXT,
        started_at INTEGER,
        updated_at INTEGER,
        account_ref TEXT,
        account_login_handle TEXT,
        model_report_revision INTEGER,
        model_report_json TEXT,
        supervision_revision INTEGER,
        supervision_report_json TEXT
      );
      CREATE TABLE core_shared_sessions_v1 (
        session_id TEXT PRIMARY KEY,
        name TEXT,
        cwd TEXT
      );
      INSERT INTO core_shared_sessions_v1 (session_id, name, cwd)
        VALUES ('rt_legacy', 'legacy-worker', '/tmp');
      INSERT INTO core_shared_runtime_status_v1 (
        runtime_id, session_id, agent_id, harness, mode, backend, status,
        started_at, updated_at, account_ref, account_login_handle,
        model_report_revision, supervision_revision
      ) VALUES (
        'rt_legacy', 'rt_legacy', 'a_legacy', 'claude', 'headless', 'acp', 'online',
        1000, 2000, 'acc_work', 'operator@example.com',
        0, 0
      );
    `);

    const rows = await canonicalRuntimes(db, { includeStopped: true });
    expect(rows).toHaveLength(1);
    expect(rows[0]?.runtimeId).toBe("rt_legacy");
    expect(rows[0]?.accountLoginHandle).toBe("operator@example.com");
    expect(rows[0]?.accountLoginName).toBe("operator@example.com");
  });
});
