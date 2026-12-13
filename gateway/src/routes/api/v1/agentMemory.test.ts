import { createClient } from "@libsql/client";
import { describe, expect, it, vi } from "vitest";
import { initSchema } from "@server/conversation/store";
import { migrateGatewayStore } from "@server/store/migrations";
import { issueOperatorBearerToken } from "@server/identity/bearer";
import { registerHuman } from "@server/identity/human";
import { NEXUS_CSRF_COOKIE, NEXUS_CSRF_HEADER } from "@shared/browserCsrf.mjs";
import { parseGoMemLimitBytes, validateAgyGoMemLimit } from "@server/api/schemas";
import { makeDispatch, type DispatchDeps } from "./$";

const DEFAULT_SETTINGS = {
  defaults: {
    memoryHigh: "2G",
    memoryMax: "3G",
    harnesses: {
      agy: {
        env: {
          GOMEMLIMIT: "1500MiB",
          GOGC: "50",
        },
      },
    },
  },
  global: {
    memoryHigh: "2G",
    memoryMax: "3G",
  },
  harnesses: {
    agy: {
      env: {
        GOMEMLIMIT: "1500MiB",
        GOGC: "50",
      },
    },
  },
  agents: {},
  applyPolicy: "next_natural_restart",
};

describe("admin agent-memory settings routes", () => {
  it("enforces admin tier + admin:* scope on both GET and PUT", async () => {
    const db = createClient({ url: ":memory:" });
    await initSchema(db);
    await migrateGatewayStore(db);
    try {
      const deps = { db, now: () => 1000 };
      const reader = await issueOperatorBearerToken(
        { name: "reader", scopes: ["message:read", "agent:read"] },
        deps,
      );
      const daemonQuery = vi.fn();
      const dispatch = makeDispatch({
        db: async () => db,
        canonicalDb: () => db,
        authMode: "remote",
        now: deps.now,
        daemonQuery,
      });

      const getRes = await dispatch(
        new Request("http://localhost/api/v1/admin/settings/agent-memory", {
          method: "GET",
          headers: { authorization: `Bearer ${reader.accessToken}` },
        }),
      );
      expect(getRes.status).toBe(403);

      const putRes = await dispatch(
        new Request("http://localhost/api/v1/admin/settings/agent-memory", {
          method: "PUT",
          headers: {
            authorization: `Bearer ${reader.accessToken}`,
            "content-type": "application/json",
          },
          body: JSON.stringify({ global: { memoryHigh: "2G", memoryMax: "3G" } }),
        }),
      );
      expect(putRes.status).toBe(403);
      expect(daemonQuery).not.toHaveBeenCalled();
    } finally {
      db.close();
    }
  });

  it("enforces CSRF on cookie-authenticated PUT", async () => {
    const db = createClient({ url: ":memory:" });
    await initSchema(db);
    await migrateGatewayStore(db);
    try {
      let nextId = 0;
      const { cookieToken } = await registerHuman(
        { name: "admin-human", password: "disposable-test-password" },
        {
          db,
          now: Date.now,
          genId: () => `memory-test-${++nextId}`,
          commands: {
            submit: async <T>() => ({ sessionId: "s_memory_test" }) as T,
          },
        },
      );
      const daemonQuery = vi.fn().mockResolvedValue(DEFAULT_SETTINGS);
      const dispatch = makeDispatch({
        db: async () => db,
        canonicalDb: () => db,
        authMode: "remote",
        daemonQuery,
      });

      const missingCsrf = await dispatch(
        new Request("http://localhost/api/v1/admin/settings/agent-memory", {
          method: "PUT",
          headers: {
            cookie: `nexus_human=${cookieToken}; ${NEXUS_CSRF_COOKIE}=csrf_tok`,
            "content-type": "application/json",
          },
          body: JSON.stringify({
            global: { memoryHigh: "2G", memoryMax: "3G" },
            harnesses: {},
            agents: {},
          }),
        }),
      );
      expect(missingCsrf.status).toBe(403);
      expect(daemonQuery).not.toHaveBeenCalled();

      const withCsrf = await dispatch(
        new Request("http://localhost/api/v1/admin/settings/agent-memory", {
          method: "PUT",
          headers: {
            cookie: `nexus_human=${cookieToken}; ${NEXUS_CSRF_COOKIE}=csrf_tok`,
            [NEXUS_CSRF_HEADER]: "csrf_tok",
            "content-type": "application/json",
          },
          body: JSON.stringify({
            global: { memoryHigh: "2G", memoryMax: "3G" },
            harnesses: {},
            agents: {},
          }),
        }),
      );
      expect(withCsrf.status).toBe(200);
      expect(daemonQuery).toHaveBeenCalledWith(
        "local.settings.agentMemory.set",
        expect.objectContaining({
          global: { memoryHigh: "2G", memoryMax: "3G" },
        }),
        expect.objectContaining({ tier: "admin" }),
      );
    } finally {
      db.close();
    }
  });

  it("round-trips GET and PUT and maps validation / daemon -32602 errors to 400 bad_request", async () => {
    const db = createClient({ url: ":memory:" });
    await initSchema(db);
    await migrateGatewayStore(db);
    try {
      const deps = { db, now: () => 1000 };
      const admin = await issueOperatorBearerToken(
        { name: "admin", scopes: ["admin:*"] },
        deps,
      );
      let current = structuredClone(DEFAULT_SETTINGS);
      const daemonQuery = vi.fn(async (method: string, params?: unknown) => {
        if (method === "local.settings.agentMemory.get") {
          return current;
        }
        if (method === "local.settings.agentMemory.set") {
          const body = params as typeof DEFAULT_SETTINGS;
          current = {
            ...DEFAULT_SETTINGS,
            global: body.global ?? current.global,
            harnesses: body.harnesses ?? current.harnesses,
            agents: body.agents ?? current.agents,
          };
          return current;
        }
        throw new Error(`unexpected method ${method}`);
      });

      const dispatch = makeDispatch({
        db: async () => db,
        canonicalDb: () => db,
        authMode: "remote",
        now: deps.now,
        daemonQuery: daemonQuery as DispatchDeps["daemonQuery"],
      });

      const getRes = await dispatch(
        new Request("http://localhost/api/v1/admin/settings/agent-memory", {
          headers: { authorization: `Bearer ${admin.accessToken}` },
        }),
      );
      expect(getRes.status).toBe(200);
      const fetched = (await getRes.json()) as typeof DEFAULT_SETTINGS;
      expect(fetched).toEqual(DEFAULT_SETTINGS);

      // Round-trip GET payload with an agent override back to PUT
      const updatedBody = {
        ...fetched,
        global: { memoryHigh: "4G", memoryMax: "6G" },
        agents: {
          a_01JTEST: {
            memoryHigh: "1.5G",
            memoryMax: "2G",
            env: { GOMEMLIMIT: "1200MiB" },
          },
        },
      };
      const putRes = await dispatch(
        new Request("http://localhost/api/v1/admin/settings/agent-memory", {
          method: "PUT",
          headers: {
            authorization: `Bearer ${admin.accessToken}`,
            "content-type": "application/json",
          },
          body: JSON.stringify(updatedBody),
        }),
      );
      expect(putRes.status).toBe(200);
      expect(await putRes.json()).toMatchObject({
        global: { memoryHigh: "4G", memoryMax: "6G" },
        agents: { a_01JTEST: { memoryHigh: "1.5G", memoryMax: "2G" } },
      });

      // Zod validation rejections -> 400 bad_request without calling daemonQuery
      daemonQuery.mockClear();
      for (const invalidPayload of [
        { global: { memoryHigh: "4G", memoryMax: "3G" } },
        { global: { memoryHigh: "0G", memoryMax: "3G" } },
        { global: { memoryHigh: "15M", memoryMax: "3G" } },
        { global: { memoryHigh: "2G=bad", memoryMax: "3G" } },
        { harnesses: { agy: { env: { NEXUS_HOME: "/tmp" } } } },
        { harnesses: { BadHarness: { env: {} } } },
        { agents: { a_1: { env: { GOOD: "line1\nline2" } } } },
        { unknownTopLevelField: true },
      ]) {
        const badRes = await dispatch(
          new Request("http://localhost/api/v1/admin/settings/agent-memory", {
            method: "PUT",
            headers: {
              authorization: `Bearer ${admin.accessToken}`,
              "content-type": "application/json",
            },
            body: JSON.stringify(invalidPayload),
          }),
        );
        expect(badRes.status).toBe(400);
        const body = (await badRes.json()) as { error: { code: string } };
        expect(body.error.code).toBe("bad_request");
      }
      expect(daemonQuery).not.toHaveBeenCalled();

      // Daemon -32602 INVALID_PARAMS also maps to 400 bad_request
      daemonQuery.mockRejectedValueOnce(
        Object.assign(new Error("daemon rejected params"), { code: -32602 }),
      );
      const daemonBad = await dispatch(
        new Request("http://localhost/api/v1/admin/settings/agent-memory", {
          method: "PUT",
          headers: {
            authorization: `Bearer ${admin.accessToken}`,
            "content-type": "application/json",
          },
          body: JSON.stringify({ global: { memoryHigh: "2G", memoryMax: "3G" } }),
        }),
      );
      expect(daemonBad.status).toBe(400);
      expect(((await daemonBad.json()) as { error: { code: string } }).error.code).toBe(
        "bad_request",
      );
    } finally {
      db.close();
    }
  });

  it("enforces admin tier, admin:* scope, and CSRF on per-agent memory routes", async () => {
    const db = createClient({ url: ":memory:" });
    await initSchema(db);
    await migrateGatewayStore(db);
    try {
      const deps = { db, now: () => 1000 };
      const reader = await issueOperatorBearerToken(
        { name: "reader", scopes: ["message:read", "agent:read"] },
        deps,
      );
      let nextId = 0;
      const { cookieToken } = await registerHuman(
        { name: "admin-human", password: "disposable-test-password" },
        {
          db,
          now: Date.now,
          genId: () => `memory-agent-test-${++nextId}`,
          commands: {
            submit: async <T>() => ({ sessionId: "s_memory_agent_test" }) as T,
          },
        },
      );
      const daemonQuery = vi.fn().mockResolvedValue({
        agentId: "a_quartz",
        harness: "agy",
        override: null,
        effective: { mode: "inherit", memoryHigh: "2G", memoryMax: "3G", agyGoMemLimit: "1500MiB" },
        global: { memoryHigh: "2G", memoryMax: "3G" },
        applyPolicy: "next_natural_restart",
        appliesToNewLaunchesOnly: true,
      });
      const dispatch = makeDispatch({
        db: async () => db,
        canonicalDb: () => db,
        authMode: "remote",
        now: deps.now,
        daemonQuery,
      });

      for (const req of [
        new Request("http://localhost/api/v1/admin/settings/agent-memory/agents/a_quartz", {
          method: "GET",
          headers: { authorization: `Bearer ${reader.accessToken}` },
        }),
        new Request("http://localhost/api/v1/admin/settings/agent-memory/agents/a_quartz", {
          method: "PUT",
          headers: {
            authorization: `Bearer ${reader.accessToken}`,
            "content-type": "application/json",
          },
          body: JSON.stringify({ mode: "none" }),
        }),
        new Request("http://localhost/api/v1/admin/settings/agent-memory/agents/a_quartz", {
          method: "DELETE",
          headers: { authorization: `Bearer ${reader.accessToken}` },
        }),
      ]) {
        const res = await dispatch(req);
        expect(res.status).toBe(403);
      }

      // Cookie PUT & DELETE without CSRF fail with 403
      for (const [method, body] of [
        ["PUT", JSON.stringify({ mode: "custom", memoryHigh: "4G", memoryMax: "6G" })],
        ["DELETE", undefined],
      ] as const) {
        const res = await dispatch(
          new Request("http://localhost/api/v1/admin/settings/agent-memory/agents/a_quartz", {
            method,
            headers: {
              cookie: `nexus_human=${cookieToken}; ${NEXUS_CSRF_COOKIE}=csrf_tok`,
              ...(body ? { "content-type": "application/json" } : {}),
            },
            ...(body ? { body } : {}),
          }),
        );
        expect(res.status).toBe(403);
      }
      expect(daemonQuery).not.toHaveBeenCalled();

      // Cookie DELETE with matching CSRF succeeds
      const okDelete = await dispatch(
        new Request("http://localhost/api/v1/admin/settings/agent-memory/agents/a_quartz", {
          method: "DELETE",
          headers: {
            cookie: `nexus_human=${cookieToken}; ${NEXUS_CSRF_COOKIE}=csrf_tok`,
            [NEXUS_CSRF_HEADER]: "csrf_tok",
          },
        }),
      );
      expect(okDelete.status).toBe(200);
      expect(daemonQuery).toHaveBeenCalledWith("local.settings.agentMemory.deleteAgent", {
        agentId: "a_quartz",
      }, expect.objectContaining({ tier: "admin" }));
    } finally {
      db.close();
    }
  });

  it("round-trips per-agent GET/PUT/DELETE with inherit, custom, none, tasksMax, and agyGoMemLimit", async () => {
    const db = createClient({ url: ":memory:" });
    await initSchema(db);
    await migrateGatewayStore(db);
    try {
      const deps = { db, now: () => 1000 };
      const admin = await issueOperatorBearerToken(
        { name: "admin", scopes: ["admin:*"] },
        deps,
      );
      const daemonQuery = vi.fn(async (method: string, params?: Record<string, unknown>) => {
        const agentId = String(params?.agentId ?? "");
        if (method === "local.settings.agentMemory.getAgent") {
          return {
            agentId,
            harness: "agy",
            override: null,
            effective: {
              mode: "inherit",
              memoryHigh: "2G",
              memoryMax: "3G",
              agyGoMemLimit: "1500MiB",
              env: { GOMEMLIMIT: "1500MiB", GOGC: "50" },
            },
            global: { memoryHigh: "2G", memoryMax: "3G" },
            applyPolicy: "next_natural_restart",
            appliesToNewLaunchesOnly: true,
          };
        }
        if (method === "local.settings.agentMemory.setAgent") {
          return {
            agentId,
            harness: "agy",
            override: params?.mode === "inherit" ? null : {
              mode: params?.mode ?? "custom",
              ...(params?.memoryHigh !== undefined ? { memoryHigh: params.memoryHigh } : {}),
              ...(params?.memoryMax !== undefined ? { memoryMax: params.memoryMax } : {}),
              ...(params?.tasksMax !== undefined ? { tasksMax: params.tasksMax } : {}),
              ...(params?.agyGoMemLimit !== undefined ? { agyGoMemLimit: params.agyGoMemLimit } : {}),
            },
            effective:
              params?.mode === "none"
                ? { mode: "none" }
                : {
                    mode: params?.mode ?? "custom",
                    memoryHigh: params?.memoryHigh ?? "2G",
                    memoryMax: params?.memoryMax ?? "3G",
                    ...(params?.tasksMax !== undefined ? { tasksMax: params.tasksMax } : {}),
                    agyGoMemLimit: params?.agyGoMemLimit ?? "1500MiB",
                  },
            global: { memoryHigh: "2G", memoryMax: "3G" },
            applyPolicy: "next_natural_restart",
            appliesToNewLaunchesOnly: true,
          };
        }
        if (method === "local.settings.agentMemory.deleteAgent") {
          return {
            agentId,
            harness: "agy",
            override: null,
            effective: { mode: "inherit", memoryHigh: "2G", memoryMax: "3G", agyGoMemLimit: "1500MiB" },
            global: { memoryHigh: "2G", memoryMax: "3G" },
            applyPolicy: "next_natural_restart",
            appliesToNewLaunchesOnly: true,
          };
        }
        throw new Error(`unexpected method ${method}`);
      });

      const dispatch = makeDispatch({
        db: async () => db,
        canonicalDb: () => db,
        authMode: "remote",
        now: deps.now,
        daemonQuery: daemonQuery as DispatchDeps["daemonQuery"],
      });

      const getRes = await dispatch(
        new Request("http://localhost/api/v1/admin/settings/agent-memory/agents/a_quartz", {
          headers: { authorization: `Bearer ${admin.accessToken}` },
        }),
      );
      expect(getRes.status).toBe(200);
      expect(await getRes.json()).toMatchObject({
        agentId: "a_quartz",
        override: null,
        effective: { mode: "inherit", memoryHigh: "2G", memoryMax: "3G" },
        appliesToNewLaunchesOnly: true,
      });

      const customRes = await dispatch(
        new Request("http://localhost/api/v1/admin/settings/agent-memory/agents/a_quartz", {
          method: "PUT",
          headers: {
            authorization: `Bearer ${admin.accessToken}`,
            "content-type": "application/json",
          },
          body: JSON.stringify({
            mode: "custom",
            memoryHigh: "4G",
            memoryMax: "6G",
            tasksMax: 512,
            agyGoMemLimit: "3000MiB",
          }),
        }),
      );
      expect(customRes.status).toBe(200);
      expect(daemonQuery).toHaveBeenCalledWith("local.settings.agentMemory.setAgent", {
        agentId: "a_quartz",
        mode: "custom",
        memoryHigh: "4G",
        memoryMax: "6G",
        tasksMax: 512,
        agyGoMemLimit: "3000MiB",
      }, expect.objectContaining({ tier: "admin" }));

      const noneRes = await dispatch(
        new Request("http://localhost/api/v1/admin/settings/agent-memory/agents/a_quartz", {
          method: "PUT",
          headers: {
            authorization: `Bearer ${admin.accessToken}`,
            "content-type": "application/json",
          },
          body: JSON.stringify({ mode: "none" }),
        }),
      );
      expect(noneRes.status).toBe(200);
      expect(await noneRes.json()).toMatchObject({
        agentId: "a_quartz",
        effective: { mode: "none" },
      });

      const delRes = await dispatch(
        new Request("http://localhost/api/v1/admin/settings/agent-memory/agents/a_quartz", {
          method: "DELETE",
          headers: { authorization: `Bearer ${admin.accessToken}` },
        }),
      );
      expect(delRes.status).toBe(200);

      // Invalid per-agent payloads and bad agentId -> 400 bad_request without calling daemonQuery
      daemonQuery.mockClear();
      for (const badId of ["bad%20id", "bad.id", "a".repeat(257)]) {
        const res = await dispatch(
          new Request(`http://localhost/api/v1/admin/settings/agent-memory/agents/${badId}`, {
            headers: { authorization: `Bearer ${admin.accessToken}` },
          }),
        );
        expect(res.status).toBe(400);
      }
      for (const invalidBody of [
        { mode: "none", memoryMax: "4G" },
        { mode: "inherit", tasksMax: 256 },
        { mode: "unlimited" },
        { mode: "custom", memoryHigh: "6G", memoryMax: "4G" },
        { mode: "custom", tasksMax: 0 },
        { mode: "custom", tasksMax: 1_000_001 },
        { mode: "custom", agyGoMemLimit: "infinity" },
        { mode: "custom", agyGoMemLimit: "2G" },
        { mode: "custom", agyGoMemLimit: "2048MB" },
        { mode: "custom", agyGoMemLimit: "2GB" },
        { mode: "custom", agyGoMemLimit: "512K" },
        { mode: "custom", agyGoMemLimit: "512M" },
        { mode: "custom", agyGoMemLimit: "1T" },
        { mode: "custom", agyGoMemLimit: "100%" },
        { mode: "custom", agyGoMemLimit: "8EiB" },
        { mode: "custom", agyGoMemLimit: "1.5GiB" },
        { mode: "custom", agyGoMemLimit: "0" },
        { mode: "custom", agyGoMemLimit: "0B" },
        { mode: "custom", agyGoMemLimit: "-1GiB" },
        { mode: "custom", agyGoMemLimit: "2gib" },
        { mode: "custom", agyGoMemLimit: "abc" },
        { mode: "custom", agyGoMemLimit: "9223372036854775808" },
        { mode: "custom", agyGoMemLimit: "8388608TiB" },
        { mode: "custom", agyGoMemLimit: "9000000TiB" },
        { mode: "custom", agyGoMemLimit: "18446744073709551615" },
        { mode: "custom", agyGoMemLimit: "2000MiB", env: { GOMEMLIMIT: "1000MiB" } },
        { mode: "custom", env: { NEXUS_HOME: "/tmp" } },
        { unknownField: true },
      ]) {
        const res = await dispatch(
          new Request("http://localhost/api/v1/admin/settings/agent-memory/agents/a_quartz", {
            method: "PUT",
            headers: {
              authorization: `Bearer ${admin.accessToken}`,
              "content-type": "application/json",
            },
            body: JSON.stringify(invalidBody),
          }),
        );
        expect(res.status).toBe(400);
        const json = (await res.json()) as { error: { code: string } };
        expect(json.error.code).toBe("bad_request");
      }
      expect(daemonQuery).not.toHaveBeenCalled();

      // Daemon -32602 (e.g., effective memoryHigh > global memoryMax) maps to 400 bad_request
      daemonQuery.mockRejectedValueOnce(
        Object.assign(new Error("agents.a_quartz: effective memoryHigh (4G) must be <= effective memoryMax (3G)"), {
          code: -32602,
        }),
      );
      const daemonReject = await dispatch(
        new Request("http://localhost/api/v1/admin/settings/agent-memory/agents/a_quartz", {
          method: "PUT",
          headers: {
            authorization: `Bearer ${admin.accessToken}`,
            "content-type": "application/json",
          },
          body: JSON.stringify({ mode: "custom", memoryHigh: "4G" }),
        }),
      );
      expect(daemonReject.status).toBe(400);

      // Valid Go GOMEMLIMIT forms (bytes, B, KiB, MiB, GiB, TiB, i64::MAX) pass REST validation
      for (const validLimit of [
        "1",
        "1B",
        "512KiB",
        "1500MiB",
        "3GiB",
        "2TiB",
        "9223372036854775807",
        "9223372036854775807B",
        "8388607TiB",
      ]) {
        const okRes = await dispatch(
          new Request("http://localhost/api/v1/admin/settings/agent-memory/agents/a_quartz", {
            method: "PUT",
            headers: {
              authorization: `Bearer ${admin.accessToken}`,
              "content-type": "application/json",
            },
            body: JSON.stringify({ mode: "custom", agyGoMemLimit: validLimit }),
          }),
        );
        expect(okRes.status).toBe(200);
      }

      // Global settings route also enforces Go GOMEMLIMIT grammar and signed int64 bounds
      daemonQuery.mockClear();
      for (const badGlobalLimit of ["2G", "1.5GiB", "9223372036854775808", "9000000TiB"]) {
        const badGlobalRes = await dispatch(
          new Request("http://localhost/api/v1/admin/settings/agent-memory", {
            method: "PUT",
            headers: {
              authorization: `Bearer ${admin.accessToken}`,
              "content-type": "application/json",
            },
            body: JSON.stringify({
              global: { memoryHigh: "2G", memoryMax: "3G", agyGoMemLimit: badGlobalLimit },
            }),
          }),
        );
        expect(badGlobalRes.status).toBe(400);
      }
      expect(daemonQuery).not.toHaveBeenCalled();
    } finally {
      db.close();
    }
  });

  it("parseGoMemLimitBytes and validateAgyGoMemLimit enforce exact Go runtime grammar and signed int64 bounds", () => {
    for (const [raw, expected] of [
      ["1", 1n],
      ["1B", 1n],
      ["512KiB", 512n * 1024n],
      ["1500MiB", 1500n * 1024n ** 2n],
      ["3GiB", 3n * 1024n ** 3n],
      ["2TiB", 2n * 1024n ** 4n],
      ["9223372036854775807", 9223372036854775807n],
      ["9223372036854775807B", 9223372036854775807n],
      ["8388607TiB", 8388607n * 1024n ** 4n],
    ] as const) {
      expect(parseGoMemLimitBytes(raw)).toBe(expected);
      expect(validateAgyGoMemLimit(raw)).toBeUndefined();
    }

    for (const bad of [
      "",
      "0",
      "0B",
      "-1GiB",
      "2G",
      "2048MB",
      "2GB",
      "512K",
      "512M",
      "1T",
      "100%",
      "8EiB",
      "1.5GiB",
      "2gib",
      "abc",
      "infinity",
      "9223372036854775808",
      "8388608TiB",
      "9000000TiB",
      "18446744073709551615",
    ]) {
      expect(() => parseGoMemLimitBytes(bad)).toThrow();
      expect(validateAgyGoMemLimit(bad)).toBeDefined();
    }
  });
});
