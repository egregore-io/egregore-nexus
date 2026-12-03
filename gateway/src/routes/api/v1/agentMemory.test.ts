import { createClient } from "@libsql/client";
import { describe, expect, it, vi } from "vitest";
import { initSchema } from "@server/conversation/store";
import { migrateGatewayStore } from "@server/store/migrations";
import { issueOperatorBearerToken } from "@server/identity/bearer";
import { registerHuman } from "@server/identity/human";
import { NEXUS_CSRF_COOKIE, NEXUS_CSRF_HEADER } from "@shared/browserCsrf.mjs";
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
});
