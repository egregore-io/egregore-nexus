import { createClient } from "@libsql/client";
import { describe, expect, it, vi } from "vitest";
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
});
