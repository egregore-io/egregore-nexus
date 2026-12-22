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

describe("GET/PUT /api/v1/agents/:aid/permissions/auto-approve", () => {
  it("toggles autoApprovePermissions true->false->true via daemon metadata.get/set, preserves other metadata, and validates body/errors", async () => {
    const db = await makeDb();
    try {
      let idSeq = 0;
      const bearerDeps = {
        db,
        now: () => 2_000_000,
        genId: () => `t1669_${++idSeq}`,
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
      // Authoritative daemon metadata bag with unrelated keys that MUST survive toggle writes.
      let daemonMetadata: Record<string, unknown> = {
        customTag: "keep-me",
        defaultMode: "auto",
      };

      // Simulate real daemon MetadataSetRequest / MetadataGetRequest contract:
      // - metadata.set REQUIRES `metadata` (rejects legacy `patch` with -32602 missing field metadata!)
      // - RFC 7396 merge patch by default for entity: "agent"
      const dispatch = makeDispatch({
        db: async () => db,
        // Intentionally make canonicalDb throw if GET ever falls back to querying identities!
        canonicalDb: async () => ({
          execute: async () => {
            throw new Error("GET auto-approve must read via daemon metadata.get, not identities");
          },
        }) as any,
        authMode: "remote",
        now: () => 2_000_000,
        daemonQuery: vi.fn(async (method: string, rawParams: unknown) => {
          const params = (rawParams ?? {}) as Record<string, unknown>;
          daemonCalls.push({ method, params });
          if (method === "metadata.get") {
            if (params.entity !== "agent" || typeof params.id !== "string") {
              throw new DaemonIpcError("invalid metadata.get request", -32602);
            }
            return {
              entity: "agent",
              id: params.id,
              agentId: params.id,
              metadata: { ...daemonMetadata },
              revision: 1,
            };
          }
          if (method === "metadata.set") {
            if (!params.metadata || typeof params.metadata !== "object" || Array.isArray(params.metadata)) {
              throw new DaemonIpcError("missing field `metadata`", -32602);
            }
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

      // 1. Initial GET defaults to true when autoApprovePermissions is unset.
      const getInitial = await dispatch(
        new Request("http://127.0.0.1:4100/api/v1/agents/a_kernel/permissions/auto-approve", {
          method: "GET",
          headers: { authorization: `Bearer ${opToken}` },
        }),
      );
      expect(getInitial.status).toBe(200);
      await expect(getInitial.json()).resolves.toEqual({
        ok: true,
        agentId: "a_kernel",
        autoApprovePermissions: true,
      });

      // 2. PUT enabled: false uses `metadata` (not `patch`) and preserves unrelated metadata keys.
      const putOff = await dispatch(
        new Request("http://127.0.0.1:4100/api/v1/agents/a_kernel/permissions/auto-approve", {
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
        agentId: "a_kernel",
        autoApprovePermissions: false,
      });
      expect(daemonMetadata).toEqual({
        customTag: "keep-me",
        defaultMode: "auto",
        autoApprovePermissions: false,
      });
      expect(daemonCalls[1]).toEqual({
        method: "metadata.set",
        params: {
          entity: "agent",
          id: "a_kernel",
          metadata: { autoApprovePermissions: false },
        },
      });

      // 3. GET truthfully reads back false via metadata.get.
      const getFalse = await dispatch(
        new Request("http://127.0.0.1:4100/api/v1/agents/a_kernel/permissions/auto-approve", {
          method: "GET",
          headers: { authorization: `Bearer ${opToken}` },
        }),
      );
      expect(getFalse.status).toBe(200);
      await expect(getFalse.json()).resolves.toEqual({
        ok: true,
        agentId: "a_kernel",
        autoApprovePermissions: false,
      });

      // 4. PUT enabled: true toggles back on while still preserving other metadata keys.
      const putOn = await dispatch(
        new Request("http://127.0.0.1:4100/api/v1/agents/a_kernel/permissions/auto-approve", {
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
        agentId: "a_kernel",
        autoApprovePermissions: true,
      });
      expect(daemonMetadata).toEqual({
        customTag: "keep-me",
        defaultMode: "auto",
        autoApprovePermissions: true,
      });

      const getTrue = await dispatch(
        new Request("http://127.0.0.1:4100/api/v1/agents/a_kernel/permissions/auto-approve", {
          method: "GET",
          headers: { authorization: `Bearer ${opToken}` },
        }),
      );
      expect(getTrue.status).toBe(200);
      await expect(getTrue.json()).resolves.toEqual({
        ok: true,
        agentId: "a_kernel",
        autoApprovePermissions: true,
      });

      // Trailing slash variant and invalid payload still validate cleanly after auth.
      const badBody = await dispatch(
        new Request("http://127.0.0.1:4100/api/v1/agents/a_kernel/permissions/auto-approve/", {
          method: "PUT",
          headers: {
            "content-type": "application/json",
            authorization: `Bearer ${opToken}`,
          },
          body: JSON.stringify({ enabled: "no" }),
        }),
      );
      expect(badBody.status).toBe(400);

      // Oversized payload is rejected cleanly with 413 instead of 500.
      const tooLarge = await dispatch(
        new Request("http://127.0.0.1:4100/api/v1/agents/a_kernel/permissions/auto-approve", {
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

  it("fails closed on metadata.get read errors instead of masking them as true, and refuses denied callers", async () => {
    const db = await makeDb();
    try {
      let idSeq = 0;
      const bearerDeps = {
        db,
        now: () => 2_000_000,
        genId: () => `t1918_${++idSeq}`,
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
              name: "kernel",
              agentId: "a_kernel",
              sessionId: "s_kernel",
              project: "default",
              kind: Kind.Agent,
              locality: Locality.Local,
              tier: Tier.Admin,
              scopes: ["agent:read", "agent:configure", "agent:admin"],
            },
            scopes: ["agent:read", "agent:configure", "agent:admin"],
          },
          bearerDeps,
        )
      ).accessToken;

      const daemonQuery = vi.fn();
      const dispatch = makeDispatch({
        db: async () => db,
        authMode: "remote",
        now: () => 2_000_000,
        daemonQuery,
      });

      // 1. Unauthenticated -> 401 without calling daemon.
      const unauthGet = await dispatch(
        new Request("http://127.0.0.1:4100/api/v1/agents/a_kernel/permissions/auto-approve", {
          method: "GET",
        }),
      );
      expect(unauthGet.status).toBe(401);
      const unauthPut = await dispatch(
        new Request("http://127.0.0.1:4100/api/v1/agents/a_kernel/permissions/auto-approve", {
          method: "PUT",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ enabled: false }),
        }),
      );
      expect(unauthPut.status).toBe(401);

      // 2. Agent caller -> 403 on both GET and PUT without touching daemon metadata.
      const agentGet = await dispatch(
        new Request("http://127.0.0.1:4100/api/v1/agents/a_kernel/permissions/auto-approve", {
          method: "GET",
          headers: { authorization: `Bearer ${agentToken}` },
        }),
      );
      expect(agentGet.status).toBe(403);
      const agentPut = await dispatch(
        new Request("http://127.0.0.1:4100/api/v1/agents/a_kernel/permissions/auto-approve", {
          method: "PUT",
          headers: {
            "content-type": "application/json",
            authorization: `Bearer ${agentToken}`,
          },
          body: JSON.stringify({ enabled: true }),
        }),
      );
      expect(agentPut.status).toBe(403);
      expect(daemonQuery).not.toHaveBeenCalled();

      // 3. Operator GET fails closed when daemon returns NOT_FOUND (-32003 -> 404), unavailable (-32000 -> 503), or malformed payload (502).
      daemonQuery.mockRejectedValueOnce(new DaemonIpcError("agent not found", -32003));
      const notFoundGet = await dispatch(
        new Request("http://127.0.0.1:4100/api/v1/agents/a_missing/permissions/auto-approve", {
          method: "GET",
          headers: { authorization: `Bearer ${opToken}` },
        }),
      );
      expect(notFoundGet.status).toBe(404);

      daemonQuery.mockRejectedValueOnce(new DaemonIpcError("daemon busy", -32000));
      const busyGet = await dispatch(
        new Request("http://127.0.0.1:4100/api/v1/agents/a_kernel/permissions/auto-approve", {
          method: "GET",
          headers: { authorization: `Bearer ${opToken}` },
        }),
      );
      expect(busyGet.status).toBe(503);

      daemonQuery.mockResolvedValueOnce({ metadata: "corrupt-string" });
      const malformedGet = await dispatch(
        new Request("http://127.0.0.1:4100/api/v1/agents/a_kernel/permissions/auto-approve", {
          method: "GET",
          headers: { authorization: `Bearer ${opToken}` },
        }),
      );
      expect(malformedGet.status).toBe(502);

      // 4. Operator PUT maps daemon NOT_FOUND (-32003) and FORBIDDEN (-32015) cleanly from both
      //    DaemonIpcError and plain ipcQuery.mjs errors (which attach numeric `.code`).
      daemonQuery.mockRejectedValueOnce(new DaemonIpcError("agent not found", -32003));
      const notFoundPut = await dispatch(
        new Request("http://127.0.0.1:4100/api/v1/agents/a_missing/permissions/auto-approve", {
          method: "PUT",
          headers: {
            "content-type": "application/json",
            authorization: `Bearer ${opToken}`,
          },
          body: JSON.stringify({ enabled: false }),
        }),
      );
      expect(notFoundPut.status).toBe(404);

      const plainForbidden = Object.assign(new Error("operator required"), { code: -32015 });
      daemonQuery.mockRejectedValueOnce(plainForbidden);
      const forbiddenPut = await dispatch(
        new Request("http://127.0.0.1:4100/api/v1/agents/a_kernel/permissions/auto-approve", {
          method: "PUT",
          headers: {
            "content-type": "application/json",
            authorization: `Bearer ${opToken}`,
          },
          body: JSON.stringify({ enabled: false }),
        }),
      );
      expect(forbiddenPut.status).toBe(403);

      const plainNotFound = Object.assign(new Error("agent missing"), { code: -32003 });
      daemonQuery.mockRejectedValueOnce(plainNotFound);
      const plainNotFoundGet = await dispatch(
        new Request("http://127.0.0.1:4100/api/v1/agents/a_missing/permissions/auto-approve", {
          method: "GET",
          headers: { authorization: `Bearer ${opToken}` },
        }),
      );
      expect(plainNotFoundGet.status).toBe(404);

      // 5. GET respects snake_case `auto_approve_permissions: false` parity with daemon store.
      daemonQuery.mockResolvedValueOnce({
        entity: "agent",
        id: "a_kernel",
        metadata: { auto_approve_permissions: false },
        revision: 3,
      });
      const snakeFalseGet = await dispatch(
        new Request("http://127.0.0.1:4100/api/v1/agents/a_kernel/permissions/auto-approve", {
          method: "GET",
          headers: { authorization: `Bearer ${opToken}` },
        }),
      );
      expect(snakeFalseGet.status).toBe(200);
      await expect(snakeFalseGet.json()).resolves.toEqual({
        ok: true,
        agentId: "a_kernel",
        autoApprovePermissions: false,
      });

      // 6. Non-operator external human caller (non-admin tier without operator authority) is denied 403.
      const memberToken = (
        await issueBearerToken(
          {
            actor: {
              name: "viewer",
              project: "default",
              kind: Kind.Human,
              locality: Locality.External,
              tier: Tier.Agent,
              scopes: ["read"],
            },
            scopes: ["read"],
          },
          bearerDeps,
        )
      ).accessToken;
      const memberGet = await dispatch(
        new Request("http://127.0.0.1:4100/api/v1/agents/a_kernel/permissions/auto-approve", {
          method: "GET",
          headers: { authorization: `Bearer ${memberToken}` },
        }),
      );
      expect(memberGet.status).toBe(403);
      const memberPut = await dispatch(
        new Request("http://127.0.0.1:4100/api/v1/agents/a_kernel/permissions/auto-approve", {
          method: "PUT",
          headers: {
            "content-type": "application/json",
            authorization: `Bearer ${memberToken}`,
          },
          body: JSON.stringify({ enabled: false }),
        }),
      );
      expect(memberPut.status).toBe(403);
    } finally {
      db.close();
    }
  });
});
