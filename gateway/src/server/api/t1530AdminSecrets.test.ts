import { createClient } from "@libsql/client";
import { describe, expect, it, vi } from "vitest";
import { Kind, Locality, Tier } from "@shared/types";
import { initSchema } from "../conversation/store";
import { issueBearerToken } from "../identity/bearer";
import { makeDispatch } from "../httpApi/v1/$";
import { migrateGatewayStore } from "../store/migrations";
import { setTransportSecret } from "../transport/secrets";
import type { ApiDeps, ApiRequest } from "./http";
import { handle } from "./router";

const ADMIN_CALLER = { name: "operator", project: "default", sessionId: "s_operator" };

describe("T-1530 GET /api/v1/admin/secrets", () => {
  it("lists secret refs and metadata only with zero value/hash/length leakage", async () => {
    const db = createClient({ url: ":memory:" });
    await migrateGatewayStore(db);
    const secretValue = "sk-super-secret-value-never-leak-9999";
    await setTransportSecret(db, "workspace-tools", secretValue, 1700000000000);
    await setTransportSecret(db, "telegram_bot_token", "bot-token-xyz", 1700000001000);

    const deps: ApiDeps = { db: vi.fn(), canonicalDb: () => db };
    const res = await handle(
      {
        method: "GET",
        path: "/api/v1/admin/secrets",
        query: {},
        headers: {},
        caller: ADMIN_CALLER,
      },
      deps,
    );
    expect(res.status).toBe(200);
    const body = res.body as { secrets: Array<Record<string, unknown>> };
    expect(body.secrets).toHaveLength(2);

    // Strict key allowlist: never return value, length, hash, prefix, suffix, or lastUsedAt.
    for (const entry of body.secrets) {
      expect(Object.keys(entry).sort()).toEqual(["agents", "label", "linked", "ref", "usedBy"]);
    }
    expect(body.secrets[0]).toEqual({
      ref: "secret://telegram_bot_token",
      label: "Telegram bot token",
      linked: true,
      usedBy: [{ kind: "transport", label: "Transport" }],
      agents: [],
    });
    expect(body.secrets[1]).toEqual({
      ref: "secret://workspace-tools",
      label: "Workspace tools",
      linked: true,
      usedBy: [{ kind: "transport", label: "Transport" }],
      agents: [],
    });

    const serialized = JSON.stringify(body);
    expect(serialized).not.toContain(secretValue);
    expect(serialized).not.toContain("bot-token-xyz");
    expect(serialized).not.toContain("never-leak");
  });

  it("refuses device principal callers with 403", async () => {
    const db = createClient({ url: ":memory:" });
    await migrateGatewayStore(db);
    const deps: ApiDeps = { db: vi.fn(), canonicalDb: () => db };
    const res = await handle(
      {
        method: "GET",
        path: "/api/v1/admin/secrets",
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
            resources: {
              agentIds: [],
              denyAgentIds: [],
              threadIds: [],
              denyThreadIds: [],
              projectIds: [],
            },
          },
        } as unknown as ApiRequest["caller"],
      },
      deps,
    );
    expect(res.status).toBe(403);
  });

  it("requires admin:* at the /api/v1/$ chokepoint (403 for message:read agent token, 200 for admin token)", async () => {
    const db = createClient({ url: ":memory:" });
    await initSchema(db);
    const canonicalDb = createClient({ url: ":memory:" });
    await migrateGatewayStore(canonicalDb);
    await setTransportSecret(canonicalDb, "workspace-tools", "super-secret-value", 1700000000000);

    let id = 0;
    const tokenDeps = {
      db,
      now: () => Date.now(),
      genId: () => `t1530_${++id}`,
      randomSecret: (prefix: string) => `${prefix}_secret_${++id}`,
    };
    const agentToken = await issueBearerToken(
      {
        actor: {
          name: "worker-agent",
          project: "default",
          kind: Kind.Agent,
          locality: Locality.Local,
          tier: Tier.Default,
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
    });

    const denied = await dispatch(
      new Request("http://localhost/api/v1/admin/secrets", {
        method: "GET",
        headers: { authorization: `Bearer ${agentToken.accessToken}` },
      }),
    );
    expect(denied.status).toBe(403);

    const allowed = await dispatch(
      new Request("http://localhost/api/v1/admin/secrets", {
        method: "GET",
        headers: { authorization: `Bearer ${adminToken.accessToken}` },
      }),
    );
    expect(allowed.status).toBe(200);
    const body = (await allowed.json()) as { secrets: Array<{ ref: string }> };
    expect(body.secrets.map((s) => s.ref)).toEqual(["secret://workspace-tools"]);
  });
});
