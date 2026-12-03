import { createClient } from "@libsql/client";
import { describe, expect, it } from "vitest";
import { initSchema } from "@server/conversation/store";
import { migrateGatewayStore } from "@server/store/migrations";
import { issueOperatorBearerToken } from "@server/identity/bearer";
import { makeDispatch } from "./$";

describe("credential management scope", () => {
  it("read-scoped Admin cannot mint, revoke itself, or revoke another credential", async () => {
    const db = createClient({ url: ":memory:" });
    await initSchema(db);
    await migrateGatewayStore(db);
    const deps = { db, now: () => 1000 };
    const reader = await issueOperatorBearerToken({ name: "recorder", scopes: ["message:read", "agent:read"] }, deps);
    const admin = await issueOperatorBearerToken({ name: "admin", scopes: ["admin:*"] }, deps);
    const dispatch = makeDispatch({ db: async () => db, canonicalDb: () => db, authMode: "remote", now: deps.now });
    const before = (await db.execute("SELECT * FROM rest_bearer_token ORDER BY token_id")).rows;
    const responses: { status: number; body: unknown }[] = [];
    for (const [method, path, body] of [
      ["POST", "/api/v1/auth/tokens", { scopes: ["message:read"] }],
      ["DELETE", `/api/v1/auth/tokens/${admin.tokenId}`, undefined],
      ["DELETE", `/api/v1/auth/tokens/${reader.tokenId}`, undefined],
    ] as const) {
      const result = await dispatch(new Request(`http://localhost${path}`, {
        method, headers: { authorization: `Bearer ${reader.accessToken}`, "content-type": "application/json" },
        ...(body ? { body: JSON.stringify(body) } : {}),
      }));
      responses.push({ status: result.status, body: await result.json() });
    }
    expect(responses.map(row => row.status)).toEqual([403, 403, 403]);
    for (const result of responses) expect(result.body).toEqual({ error: { code: "forbidden", message: "requires admin tier and admin:* scope" } });
    const read = await dispatch(new Request("http://localhost/api/v1/threads", {
      headers: { authorization: `Bearer ${reader.accessToken}` },
    }));
    expect(read.status).toBe(200);
    const refreshWithoutSecret = await dispatch(new Request("http://localhost/api/v1/auth/tokens/refresh", {
      method: "POST", headers: { authorization: `Bearer ${reader.accessToken}`, "content-type": "application/json" },
      body: JSON.stringify({ scopes: ["admin:*"] }),
    }));
    expect(refreshWithoutSecret.status).toBe(400);
    // Authentication usage timestamps may advance; credential authority cannot.
    const after = (await db.execute("SELECT * FROM rest_bearer_token ORDER BY token_id")).rows;
    expect(after.map(({ last_used_at: _, ...row }) => row)).toEqual(before.map(({ last_used_at: _, ...row }) => row));
    db.close();
  });

  it("separate refresh-secret possession rotates only the original read authority", async () => {
    const db = createClient({ url: ":memory:" });
    await initSchema(db);
    try {
      const scopes = ["message:read", "agent:read"] as const;
      const reader = await issueOperatorBearerToken({ name: "reader", scopes: [...scopes] }, { db, now: () => 1000 });
      const dispatch = makeDispatch({ db: async () => db, authMode: "remote", now: () => 1000 });
      const refresh = await dispatch(new Request("http://localhost/api/v1/auth/tokens/refresh", {
        method: "POST", headers: { "content-type": "application/json" },
        body: JSON.stringify({ refreshToken: reader.refreshToken, scopes: ["admin:*"] }),
      }));
      expect(refresh.status).toBe(201);
      const rotated = await refresh.json() as { accessToken: string; tokenId: string; scopes: string[] };
      expect(rotated.scopes.sort()).toEqual([...scopes].sort());
      const revoke = await dispatch(new Request(`http://localhost/api/v1/auth/tokens/${rotated.tokenId}`, {
        method: "DELETE", headers: { authorization: `Bearer ${rotated.accessToken}` },
      }));
      expect(revoke.status).toBe(403);
    } finally { db.close(); }
  });

  it("admin:* retains mint/revoke; local operator bootstrap remains explicit", async () => {
    const db = createClient({ url: ":memory:" });
    await initSchema(db);
    const dispatch = makeDispatch({ db: async () => db, authMode: "local", now: () => 1000 });
    const bootstrap = await dispatch(new Request("http://localhost/api/v1/auth/operator-token", {
      method: "POST", headers: { "content-type": "application/json" },
      body: JSON.stringify({ name: "operator", scopes: ["admin:*"] }),
    }));
    expect(bootstrap.status).toBe(201);
    const admin = await bootstrap.json() as { accessToken: string };
    const issued = await dispatch(new Request("http://localhost/api/v1/auth/tokens", {
      method: "POST", headers: { authorization: `Bearer ${admin.accessToken}`, "content-type": "application/json" },
      body: JSON.stringify({ scopes: ["message:read", "agent:read"] }),
    }));
    expect(issued.status).toBe(201);
    const child = await issued.json() as { tokenId: string; accessToken: string };
    const forbiddenBootstrap = await dispatch(new Request("http://localhost/api/v1/auth/operator-token", {
      method: "POST", headers: { authorization: `Bearer ${child.accessToken}`, "content-type": "application/json" },
      body: JSON.stringify({ name: "not-local", scopes: ["admin:*"] }),
    }));
    expect(forbiddenBootstrap.status).toBe(403);
    const revoked = await dispatch(new Request(`http://localhost/api/v1/auth/tokens/${child.tokenId}`, {
      method: "DELETE", headers: { authorization: `Bearer ${admin.accessToken}` },
    }));
    expect(revoked.status).toBe(200);
    db.close();
  });
});
