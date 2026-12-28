import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createClient } from "@libsql/client";
import { describe, expect, it, vi } from "vitest";
import { Kind, Locality, Tier } from "@shared/types";
import { initSchema } from "../conversation/store";
import { issueBearerToken } from "../identity/bearer";
import { makeDispatch } from "../httpApi/v1/$";
import { migrateGatewayStore } from "../store/migrations";
import { applyGatewayDurableTestSchema, seedTestIdentity, seedTestRuntime } from "../store/tests/durableTestSchema";
import {
  AdminMemoryTracker,
  parseMemorySpecToBytes,
  readLiveCgroupAgentMemoryBytes,
  type AdminMemoryUsageResponse,
} from "./adminMemoryUsage";
import type { ApiDeps, ApiRequest } from "./http";
import { handle } from "./router";

const ADMIN_CALLER = { name: "Owner", project: "default", sessionId: "s_operator" };

describe("GET /api/v1/admin/memory", () => {
  it("parses memory size specs and returns machine, per-agent limits/peaks, and restarts", async () => {
    expect(parseMemorySpecToBytes("3G")).toBe(3 * 1024 ** 3);
    expect(parseMemorySpecToBytes("1500MiB")).toBe(1500 * 1024 ** 2);
    expect(parseMemorySpecToBytes("none")).toBeNull();

    const db = createClient({ url: ":memory:" });
    await migrateGatewayStore(db);
    await applyGatewayDurableTestSchema(db);
    await seedTestIdentity(db, { agentId: "a_timber", name: "Timber", role: "agent", tier: "agent" });
    await seedTestIdentity(db, { agentId: "a_rover", name: "Rover", role: "agent", tier: "agent" });
    await seedTestRuntime(db, { runtimeId: "rt_t", agentId: "a_timber", sessionId: "s_t", harness: "codex", mode: "headless", backend: "acp", cwd: "/w", status: "busy", updatedAt: 2 });
    await seedTestRuntime(db, { runtimeId: "rt_r", agentId: "a_rover", sessionId: "s_r", harness: "claude", mode: "headless", backend: "acp", cwd: "/w", status: "online", updatedAt: 2 });

    const tracker = new AdminMemoryTracker();
    const nowMs = Date.UTC(2026, 11, 16, 10, 15, 0);
    tracker.recordRestart({
      agentId: "a_timber",
      atMs: nowMs - 60_000,
      trigger: "manual",
      reason: "user",
      actor: "Owner",
    });

    const deps: ApiDeps = {
      db: vi.fn(),
      canonicalDb: () => db,
      now: () => nowMs,
      memoryTracker: tracker,
      fetchAgentMemoryBytes: async () => ({
        a_timber: 2 * 1024 ** 3,
        a_rover: 1024 ** 3,
      }),
      daemonQuery: (async () => ({
        defaults: { memoryMax: "3G" },
        global: { enabled: true, memoryMax: "4G" },
        harnesses: { codex: { memoryMax: "6G" } },
        agents: {},
      })) as ApiDeps["daemonQuery"],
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
    // Timber = 6G (codex override) + Rover = 4G (global) = 10G
    expect(body.machine.limitBytes).toBe(10 * 1024 ** 3);
    expect(body.machine.history).toHaveLength(1);
    expect(body.agents).toHaveLength(2);
    const runningAgent = body.agents.find((a) => a.agentId === "a_timber")!;
    expect(runningAgent.state).toBe("running");
    expect(runningAgent.limitBytes).toBe(6 * 1024 ** 3);
    expect(body.restarts).toHaveLength(1);
    expect(body.restarts[0]).toMatchObject({
      agentId: "a_timber",
      trigger: "manual",
      reason: "user",
      actor: "Owner",
    });

    // Filtering by agentId keeps machine intact while filtering agents[] and restarts[].
    const filtered = await handle(
      {
        method: "GET",
        path: "/api/v1/admin/memory",
        query: { agentId: "a_rover" },
        headers: {},
        caller: ADMIN_CALLER,
      },
      deps,
    );
    expect(filtered.status).toBe(200);
    const fBody = filtered.body as AdminMemoryUsageResponse;
    expect(fBody.machine.currentBytes).toBe(3 * 1024 ** 3);
    expect(fBody.agents.map((a) => a.agentId)).toEqual(["a_rover"]);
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

  it("uses nowStore m.agent for harness limit overrides and excludes remote peer agents", async () => {
    const tracker = new AdminMemoryTracker();
    const nowMs = Date.UTC(2026, 11, 16, 11, 0, 0);
    const deps: ApiDeps = {
      db: vi.fn(),
      now: () => nowMs,
      memoryTracker: tracker,
      nowStore: {
        getMembers: () => [
          {
            agentId: "a_local_codex",
            sessionId: "s_local_codex",
            name: "LocalCodex",
            kind: "agent",
            agent: "codex",
            presence: "busy",
            remote: false,
          },
          {
            agentId: "a_remote_peer",
            sessionId: "s_remote_peer",
            name: "RemotePeer",
            kind: "agent",
            agent: "codex",
            presence: "online",
            remote: true,
          },
        ],
      } as unknown as ApiDeps["nowStore"],
      fetchAgentMemoryBytes: async () => ({
        a_local_codex: 1_500_000_000,
        a_remote_peer: 9_000_000_000,
      }),
      daemonQuery: (async () => ({
        defaults: { memoryMax: "3G" },
        global: { enabled: true, memoryMax: "4G" },
        harnesses: { codex: { memoryMax: "6G" } },
        agents: {},
      })) as ApiDeps["daemonQuery"],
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
    expect(body.agents.map((a) => a.agentId)).toEqual(["a_local_codex"]);
    expect(body.agents[0]!.limitBytes).toBe(6 * 1024 ** 3);
    expect(body.machine.limitBytes).toBe(6 * 1024 ** 3);
    expect(body.machine.currentBytes).toBe(1_500_000_000);
  });

  it("reads Linux cgroup v2 memory.current for ACP and MUX agent scopes", () => {
    const dir = mkdtempSync(join(tmpdir(), "t1526-cgroup-"));
    try {
      const acpScope = join(dir, "nexus-acp-a_s_1111-1234-1.scope");
      const muxScope = join(dir, "nexus-mux-s_2222-5678-2.scope");
      const otherSvc = join(dir, "nexus-daemon.service");
      mkdirSync(acpScope);
      mkdirSync(muxScope);
      mkdirSync(otherSvc);
      writeFileSync(join(acpScope, "memory.current"), "383401984\n");
      writeFileSync(join(muxScope, "memory.current"), "923398144\n");
      writeFileSync(join(otherSvc, "memory.current"), "111111111\n");

      const reading = readLiveCgroupAgentMemoryBytes({
        cgroupDir: dir,
        sessionToAgentId: new Map([["s_2222", "a_s_2222"]]),
      });
      expect(reading).toEqual({
        a_s_1111: 383401984,
        a_s_2222: 923398144,
      });
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("requires admin:* at the /api/v1/$ chokepoint (403 for message:read agent token, 200 for admin token)", async () => {
    const db = createClient({ url: ":memory:" });
    await initSchema(db);
    const canonicalDb = createClient({ url: ":memory:" });
    await migrateGatewayStore(canonicalDb);
    await applyGatewayDurableTestSchema(canonicalDb);

    let id = 0;
    const tokenDeps = {
      db,
      now: () => Date.now(),
      genId: () => `t1526_${++id}`,
      randomSecret: (prefix: string) => `${prefix}_secret_${++id}`,
    };
    const agentToken = await issueBearerToken(
      {
        actor: {
          name: "worker-agent",
          project: "default",
          kind: Kind.Agent,
          locality: Locality.Local,
          tier: Tier.Agent,
          scopes: ["message:read"],
        },
        scopes: ["message:read"],
      },
      tokenDeps,
    );
    const adminToken = await issueBearerToken(
      {
        actor: {
          name: "operator-admin",
          project: "default",
          kind: Kind.Human,
          locality: Locality.Local,
          tier: Tier.Admin,
          scopes: ["admin:*"],
        },
        scopes: ["admin:*"],
      },
      tokenDeps,
    );

    const dispatch = makeDispatch({
      db: async () => db,
      canonicalDb: () => canonicalDb,
      authMode: "remote",
      fetchAgentMemoryBytes: async () => ({}),
    });

    const denied = await dispatch(
      new Request("http://localhost/api/v1/admin/memory", {
        method: "GET",
        headers: { authorization: `Bearer ${agentToken.accessToken}` },
      }),
    );
    expect(denied.status).toBe(403);

    const allowed = await dispatch(
      new Request("http://localhost/api/v1/admin/memory", {
        method: "GET",
        headers: { authorization: `Bearer ${adminToken.accessToken}` },
      }),
    );
    expect(allowed.status).toBe(200);
  });
});
