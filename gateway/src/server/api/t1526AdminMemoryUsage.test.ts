import { createClient } from "@libsql/client";
import { describe, expect, it, vi } from "vitest";
import { migrateGatewayStore } from "../store/migrations";
import {
  AdminMemoryTracker,
  parseMemorySpecToBytes,
  type AdminMemoryUsageResponse,
} from "./adminMemoryUsage";
import type { ApiDeps, ApiRequest } from "./http";
import { handle } from "./router";

const ADMIN_CALLER = { name: "Earl", project: "default", sessionId: "s_operator" };

describe("T-1526 GET /api/v1/admin/memory", () => {
  it("parses memory size specs and returns machine, per-agent limits/peaks, and restarts", async () => {
    expect(parseMemorySpecToBytes("3G")).toBe(3 * 1024 ** 3);
    expect(parseMemorySpecToBytes("1500MiB")).toBe(1500 * 1024 ** 2);
    expect(parseMemorySpecToBytes("none")).toBeNull();

    const db = createClient({ url: ":memory:" });
    await migrateGatewayStore(db);
    await db.batch(
      [
        "INSERT INTO identities VALUES ('a_theo','Theo',NULL,'agent','agent','{}',1)",
        "INSERT INTO identities VALUES ('a_rook','Rook',NULL,'agent','agent','{}',1)",
        "INSERT INTO runtime_descriptors (runtime_id,agent_id,session_id,harness,mode,backend,cwd,native_resume_key,status,updated_at) VALUES ('rt_t','a_theo','s_t','codex','headless','acp','/w',NULL,'busy',2)",
        "INSERT INTO runtime_descriptors (runtime_id,agent_id,session_id,harness,mode,backend,cwd,native_resume_key,status,updated_at) VALUES ('rt_r','a_rook','s_r','claude','headless','acp','/w',NULL,'online',2)",
      ],
      "write",
    );

    const tracker = new AdminMemoryTracker();
    const nowMs = Date.UTC(2026, 11, 16, 10, 15, 0);
    tracker.recordRestart({
      agentId: "a_theo",
      atMs: nowMs - 60_000,
      trigger: "manual",
      reason: "user",
      actor: "Earl",
    });

    const deps: ApiDeps = {
      db: vi.fn(),
      canonicalDb: () => db,
      now: () => nowMs,
      memoryTracker: tracker,
      fetchAgentMemoryBytes: async () => ({
        a_theo: 2 * 1024 ** 3,
        a_rook: 1024 ** 3,
      }),
      daemonQuery: async () => ({
        defaults: { memoryMax: "3G" },
        global: { enabled: true, memoryMax: "4G" },
        harnesses: { codex: { memoryMax: "6G" } },
        agents: {},
      }),
    };

    const res = await handle(
      {
        method: "GET",
        path: "/api/v1/admin/memory",
        query: {},
        headers: {},
        caller: ADMIN_CALLER,
      },
      deps,
    );
    expect(res.status).toBe(200);
    const body = res.body as AdminMemoryUsageResponse;
    expect(body.machine.currentBytes).toBe(3 * 1024 ** 3);
    expect(body.machine.peakBytes).toBe(3 * 1024 ** 3);
    // Theo = 6G (codex override) + Rook = 4G (global) = 10G
    expect(body.machine.limitBytes).toBe(10 * 1024 ** 3);
    expect(body.machine.history).toHaveLength(1);
    expect(body.agents).toHaveLength(2);
    const theo = body.agents.find((a) => a.agentId === "a_theo")!;
    expect(theo.state).toBe("running");
    expect(theo.limitBytes).toBe(6 * 1024 ** 3);
    expect(body.restarts).toHaveLength(1);
    expect(body.restarts[0]).toMatchObject({
      agentId: "a_theo",
      trigger: "manual",
      reason: "user",
      actor: "Earl",
    });

    // Filtering by agentId keeps machine intact while filtering agents[] and restarts[].
    const filtered = await handle(
      {
        method: "GET",
        path: "/api/v1/admin/memory",
        query: { agentId: "a_rook" },
        headers: {},
        caller: ADMIN_CALLER,
      },
      deps,
    );
    expect(filtered.status).toBe(200);
    const fBody = filtered.body as AdminMemoryUsageResponse;
    expect(fBody.machine.currentBytes).toBe(3 * 1024 ** 3);
    expect(fBody.agents.map((a) => a.agentId)).toEqual(["a_rook"]);
    expect(fBody.restarts).toHaveLength(0);
  });

  it("returns empty readings cleanly when no samples exist and refuses device callers", async () => {
    const tracker = new AdminMemoryTracker();
    const deps: ApiDeps = {
      db: vi.fn(),
      now: () => Date.UTC(2026, 11, 16, 10, 0, 0),
      memoryTracker: tracker,
    };
    const empty = await handle(
      {
        method: "GET",
        path: "/api/v1/admin/memory",
        query: {},
        headers: {},
        caller: ADMIN_CALLER,
      },
      deps,
    );
    expect(empty.status).toBe(200);
    expect(empty.body).toEqual({
      machine: { currentBytes: 0, peakBytes: 0, limitBytes: null, history: [] },
      agents: [],
      restarts: [],
    });

    const denied = await handle(
      {
        method: "GET",
        path: "/api/v1/admin/memory",
        query: {},
        headers: {},
        caller: {
          name: "device-1",
          project: "default",
          sessionId: "s_dev",
          devicePrincipal: {
            deviceId: "d1",
            ownerHumanId: "h1",
            scopes: ["agent.read"],
            resources: { agentIds: [], denyAgentIds: [], threadIds: [], denyThreadIds: [], projectIds: [] },
          },
        } as unknown as ApiRequest["caller"],
      },
      deps,
    );
    expect(denied.status).toBe(403);
  });
});
