// @vitest-environment node
import { describe, expect, it, vi } from "vitest";
import { createClient } from "@libsql/client";

import { initSchema } from "@server/conversation/store";
import { DaemonIpcError } from "@server/daemon/ipc";
import { issueBearerToken } from "@server/identity/bearer";
import { Kind, Locality, Tier } from "@shared/types";
import { makeDispatch } from "./$";

async function makeDb() {
  const db = createClient({ url: ":memory:" });
  await initSchema(db);
  return db;
}

describe("GET/PUT /api/v1/agents/:aid/proxy", () => {
  it("toggles proxyEnabled true->false->true via daemon metadata.get/set, preserves other metadata, and validates body/errors", async () => {
    const db = await makeDb();
    try {
      let idSeq = 0;
      const bearerDeps = {
        db,
        now: () => 2_000_000,
        genId: () => `proxy_switch_${++idSeq}`,
        randomSecret: (prefix: string) => `${prefix}_secret_${++idSeq}`,
      };
      const opToken = (
        await issueBearerToken(
          {
            actor: {
              name: "owner",
              project: "default",
              kind: Kind.Human,
              locality: Locality.Local,
              tier: Tier.Admin,
              scopes: ["admin:*"],
            },
            scopes: ["admin:*"],
          },
          bearerDeps,
        )
      ).accessToken;

      const daemonCalls: Array<{ method: string; params: Record<string, unknown> }> = [];
      let daemonMetadata: Record<string, unknown> = {
        customTag: "keep-me",
        defaultMode: "auto",
      };

      const dispatch = makeDispatch({
        db: async () => db,
        canonicalDb: async () => ({
          execute: async () => {
            throw new Error("GET proxy must read via daemon metadata.get, not identities");
          },
        }) as any,
        authMode: "remote",
        now: () => 2_000_000,
        daemonQuery: vi.fn(async (method: string, rawParams: unknown) => {
          const params = (rawParams ?? {}) as Record<string, unknown>;
          daemonCalls.push({ method, params });
          if (method === "metadata.get") {
            return {
              entity: "agent",
              id: params.id,
              agentId: params.id,
              metadata: { ...daemonMetadata },
              revision: 1,
            };
          }
          if (method === "metadata.set") {
            daemonMetadata = {
              ...daemonMetadata,
              ...(params.metadata as Record<string, unknown>),
            };
            return {
              entity: "agent",
              id: params.id,
              agentId: params.id,
              metadata: { ...daemonMetadata },
              revision: 2,
            };
          }
          return { ok: true };
        }) as any,
      });

      // 1. Default GET returns proxyEnabled: true when unset.
      const getInitial = await dispatch(
        new Request("http://127.0.0.1:4100/api/v1/agents/a_worker/proxy", {
          method: "GET",
          headers: { authorization: `Bearer ${opToken}` },
        }),
      );
      expect(getInitial.status).toBe(200);
      await expect(getInitial.json()).resolves.toEqual({
        ok: true,
        agentId: "a_worker",
        proxyEnabled: true,
      });

      // 2. PUT enabled: false persists proxyEnabled: false and keeps unrelated metadata.
      const putOff = await dispatch(
        new Request("http://127.0.0.1:4100/api/v1/agents/a_worker/proxy", {
          method: "PUT",
          headers: {
            "content-type": "application/json",
            authorization: `Bearer ${opToken}`,
          },
          body: JSON.stringify({ enabled: false }),
        }),
      );
      expect(putOff.status).toBe(200);
      await expect(putOff.json()).resolves.toEqual({
        ok: true,
        agentId: "a_worker",
        proxyEnabled: false,
      });
      expect(daemonMetadata).toEqual({
        customTag: "keep-me",
        defaultMode: "auto",
        proxyEnabled: false,
      });
      expect(daemonCalls[1]).toEqual({
        method: "metadata.set",
        params: {
          entity: "agent",
          id: "a_worker",
          metadata: { proxyEnabled: false },
        },
      });

      // 3. GET reflects false.
      const getFalse = await dispatch(
        new Request("http://127.0.0.1:4100/api/v1/agents/a_worker/proxy", {
          method: "GET",
          headers: { authorization: `Bearer ${opToken}` },
        }),
      );
      expect(getFalse.status).toBe(200);
      await expect(getFalse.json()).resolves.toEqual({
        ok: true,
        agentId: "a_worker",
        proxyEnabled: false,
      });

      // 4. PUT enabled: true toggles back on.
      const putOn = await dispatch(
        new Request("http://127.0.0.1:4100/api/v1/agents/a_worker/proxy", {
          method: "PUT",
          headers: {
            "content-type": "application/json",
            authorization: `Bearer ${opToken}`,
          },
          body: JSON.stringify({ enabled: true }),
        }),
      );
      expect(putOn.status).toBe(200);
      await expect(putOn.json()).resolves.toEqual({
        ok: true,
        agentId: "a_worker",
        proxyEnabled: true,
      });

      // 5. Invalid body and oversized payload are rejected cleanly.
      const badBody = await dispatch(
        new Request("http://127.0.0.1:4100/api/v1/agents/a_worker/proxy", {
          method: "PUT",
          headers: {
            "content-type": "application/json",
            authorization: `Bearer ${opToken}`,
          },
          body: JSON.stringify({ enabled: "off" }),
        }),
      );
      expect(badBody.status).toBe(400);

      const tooLarge = await dispatch(
        new Request("http://127.0.0.1:4100/api/v1/agents/a_worker/proxy", {
          method: "PUT",
          headers: {
            "content-type": "application/json",
            authorization: `Bearer ${opToken}`,
          },
          body: JSON.stringify({ enabled: false, pad: "x".repeat(5000) }),
        }),
      );
      expect(tooLarge.status).toBe(413);
    } finally {
      db.close();
    }
  });

  it("refuses agent callers with 403 and propagates daemon account-isolation refusals with 400", async () => {
    const db = await makeDb();
    try {
      let idSeq = 0;
      const bearerDeps = {
        db,
        now: () => 2_000_000,
        genId: () => `proxy_acl_${++idSeq}`,
        randomSecret: (prefix: string) => `${prefix}_secret_${++idSeq}`,
      };
      const opToken = (
        await issueBearerToken(
          {
            actor: {
              name: "owner",
              project: "default",
              kind: Kind.Human,
              locality: Locality.Local,
              tier: Tier.Admin,
              scopes: ["admin:*"],
            },
            scopes: ["admin:*"],
          },
          bearerDeps,
        )
      ).accessToken;
      const agentToken = (
        await issueBearerToken(
          {
            actor: {
              name: "worker-1",
              project: "default",
              agentId: "a_worker",
              kind: Kind.Agent,
              locality: Locality.Local,
              tier: Tier.Agent,
              scopes: ["agent:*"],
            },
            scopes: ["agent:*"],
          },
          bearerDeps,
        )
      ).accessToken;

      const refusalReason =
        "cannot disable proxy for agent 'a_worker': attached Antigravity vault account 'acc_1' requires the local proxy";
      const daemonQuery = vi.fn(async (method: string) => {
        if (method === "metadata.set") {
          throw new DaemonIpcError(refusalReason, -32602);
        }
        return { entity: "agent", id: "a_worker", metadata: { proxy_enabled: false }, revision: 1 };
      });
      const dispatch = makeDispatch({
        db: async () => db,
        authMode: "remote",
        now: () => 2_000_000,
        daemonQuery: daemonQuery as any,
      });

      // Agent caller cannot read or toggle proxy setting.
      const agentGet = await dispatch(
        new Request("http://127.0.0.1:4100/api/v1/agents/a_worker/proxy", {
          method: "GET",
          headers: { authorization: `Bearer ${agentToken}` },
        }),
      );
      expect(agentGet.status).toBe(403);

      const agentPut = await dispatch(
        new Request("http://127.0.0.1:4100/api/v1/agents/a_worker/proxy", {
          method: "PUT",
          headers: {
            "content-type": "application/json",
            authorization: `Bearer ${agentToken}`,
          },
          body: JSON.stringify({ enabled: false }),
        }),
      );
      expect(agentPut.status).toBe(403);
      expect(daemonQuery).not.toHaveBeenCalled();

      // GET respects snake_case `proxy_enabled: false`.
      const opGet = await dispatch(
        new Request("http://127.0.0.1:4100/api/v1/agents/a_worker/proxy", {
          method: "GET",
          headers: { authorization: `Bearer ${opToken}` },
        }),
      );
      expect(opGet.status).toBe(200);
      await expect(opGet.json()).resolves.toEqual({
        ok: true,
        agentId: "a_worker",
        proxyEnabled: false,
      });

      // Daemon account-isolation refusal surfaces with 400 and exact reason.
      const opPutRefused = await dispatch(
        new Request("http://127.0.0.1:4100/api/v1/agents/a_worker/proxy", {
          method: "PUT",
          headers: {
            "content-type": "application/json",
            authorization: `Bearer ${opToken}`,
          },
          body: JSON.stringify({ enabled: false }),
        }),
      );
      expect(opPutRefused.status).toBe(400);
      await expect(opPutRefused.json()).resolves.toEqual({
        error: {
          code: "bad_request",
          message: refusalReason,
        },
      });
    } finally {
      db.close();
    }
  });
});
