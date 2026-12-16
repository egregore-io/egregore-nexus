import { describe, expect, it, vi } from "vitest";
import { createClient } from "@libsql/client";

import { initSchema } from "@server/conversation/store";
import { issueBearerToken } from "@server/identity/bearer";
import { Kind, Locality, Tier } from "@shared/types";
import { makeDispatch } from "./$";

async function makeDb() {
  const db = createClient({ url: ":memory:" });
  await initSchema(db);
  await db.execute(
    "CREATE TABLE IF NOT EXISTS identities (agent_id TEXT PRIMARY KEY, metadata_json TEXT)",
  );
  return db;
}

describe("T-1669: PUT /api/v1/agents/:aid/permissions/auto-approve skips eager body read", () => {
  it("toggles autoApprovePermissions off and on without ReadableStream-locked 500", async () => {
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
              name: "earl",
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

      const metadataPatches: Array<{ method: string; params: Record<string, unknown> }> = [];
      let storedMetadata = JSON.stringify({ autoApprovePermissions: true });

      const dispatch = makeDispatch({
        db: async () => db,
        canonicalDb: async () => ({
          execute: async () => ({ rows: [{ metadata_json: storedMetadata }] }),
        }) as any,
        authMode: "remote",
        now: () => 2_000_000,
        daemonQuery: vi.fn(async (method: string, params: Record<string, unknown>) => {
          metadataPatches.push({ method, params });
          if (method === "metadata.set" && params.patch && typeof params.patch === "object") {
            storedMetadata = JSON.stringify(params.patch);
          }
          return { ok: true };
        }),
      });

      const putOff = await dispatch(
        new Request("http://127.0.0.1:4100/api/v1/agents/a_kalman/permissions/auto-approve", {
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
        agentId: "a_kalman",
        autoApprovePermissions: false,
      });
      expect(metadataPatches).toEqual([
        {
          method: "metadata.set",
          params: {
            entity: "agent",
            id: "a_kalman",
            patch: { autoApprovePermissions: false },
          },
        },
      ]);

      // GET reads back the updated autoApprovePermissions: false.
      const getRes = await dispatch(
        new Request("http://127.0.0.1:4100/api/v1/agents/a_kalman/permissions/auto-approve", {
          method: "GET",
          headers: { authorization: `Bearer ${opToken}` },
        }),
      );
      expect(getRes.status).toBe(200);
      await expect(getRes.json()).resolves.toEqual({
        ok: true,
        agentId: "a_kalman",
        autoApprovePermissions: false,
      });

      // Trailing slash variant and invalid payload still validate cleanly after auth.
      const badBody = await dispatch(
        new Request("http://127.0.0.1:4100/api/v1/agents/a_kalman/permissions/auto-approve/", {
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
        new Request("http://127.0.0.1:4100/api/v1/agents/a_kalman/permissions/auto-approve", {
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
});
