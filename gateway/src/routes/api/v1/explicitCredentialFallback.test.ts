import { createClient, type Client } from "@libsql/client";
import { describe, expect, it } from "vitest";
import { initSchema } from "@server/conversation/store";
import { issueOperatorBearerToken } from "@server/identity/bearer";
import { registerHuman } from "@server/identity/human";
import type { CommandIntentSender } from "@server/api/http";
import { makeDispatch } from "./$";

const scopes = ["agent:read", "message:read"];
const now = () => 10_000;
const rows = async (db: Client) => (await db.execute(`SELECT credential_id AS token_id, scopes_json, expires_at, revoked_at,
  json_extract(metadata_json, '$.actor_name') AS actor_name,
  json_extract(metadata_json, '$.actor_session_id') AS actor_session_id
  FROM gateway_credentials WHERE kind = 'bearer' ORDER BY credential_id`)).rows;

async function human(db: Client) {
  let id = 0;
  return registerHuman({ name: "signed-in-human", password: "disposable-test-password" }, {
    db, now, genId: () => `human_${++id}`,
    commands: { submit: async () => ({ sessionId: "s_human" }) } as unknown as CommandIntentSender,
  });
}

function request(path: string, cookie?: string, authorization?: string, method = "POST", body: unknown = { scopes }) {
  return new Request(`http://localhost${path}`, {
    method,
    headers: { "content-type": "application/json", ...(cookie !== undefined ? { cookie } : {}),
      ...(authorization !== undefined ? { authorization } : {}), "x-nexus-csrf": "test-csrf" },
    ...(method === "POST" ? { body: JSON.stringify(body) } : {}),
  });
}

describe("credential management never acquires local authority from invalid explicit auth", () => {
  for (const cookie of ["nexus_human=unknown", "nexus_human=", "nexus_human", "other=ok; nexus_human", "nexus_human = invalid"])
    it.each(["mint", "revoke", "refresh"])(`${JSON.stringify(cookie)} refuses %s without credential mutation`, async operation => {
      const db = createClient({ url: ":memory:" });
      await initSchema(db);
      try {
        const existing = await issueOperatorBearerToken({ name: "existing", scopes }, { db, now });
        const dispatch = makeDispatch({ db: async () => db, authMode: "local", now });
        const before = await rows(db);
        const path = operation === "mint" ? "/api/v1/auth/tokens"
          : operation === "refresh" ? "/api/v1/auth/tokens/refresh"
          : `/api/v1/auth/tokens/${existing.tokenId}`;
        const response = await dispatch(request(path, cookie, undefined,
          operation === "revoke" ? "DELETE" : "POST",
          operation === "refresh" ? { refreshToken: existing.refreshToken } : { name: "not-a-new-operator", scopes }));
        expect({ status: response.status, rows: await rows(db) }).toEqual({ status: 401, rows: before });
        expect(await response.json()).toEqual({ error: { code: "unauthorized", message: "invalid explicit credential" } });
      } finally { db.close(); }
    });

  it("a previously valid but removed human session cannot mint as local operator", async () => {
    const db = createClient({ url: ":memory:" });
    await initSchema(db);
    try {
      const login = await human(db);
      await db.execute("DELETE FROM gateway_human_session");
      const dispatch = makeDispatch({ db: async () => db, authMode: "local", now });
      const before = await rows(db);
      const response = await dispatch(request("/api/v1/auth/tokens", `nexus_human=${login.cookieToken}`));
      expect({ status: response.status, rows: await rows(db) }).toEqual({ status: 401, rows: before });
    } finally { db.close(); }
  });

  it.each(["", "Bearer", "Basic invalid", "Bearer   "])("malformed explicit Authorization %j does not mint tokens", async authorization => {
    const db = createClient({ url: ":memory:" });
    await initSchema(db);
    try {
      const dispatch = makeDispatch({ db: async () => db, authMode: "local", now });
      const response = await dispatch(request("/api/v1/auth/tokens", undefined, authorization, "POST", { name: "operator", scopes }));
      expect({ status: response.status, rows: await rows(db) }).toEqual({ status: 401, rows: [] });
    } finally { db.close(); }
  });

  it.each(["local", "remote"] as const)("valid cookie retains precedence and CSRF in %s mode", async authMode => {
    const db = createClient({ url: ":memory:" });
    await initSchema(db);
    try {
      const login = await human(db);
      const dispatch = makeDispatch({ db: async () => db, authMode, now });
      const response = await dispatch(request("/api/v1/auth/tokens",
        `nexus_human=${login.cookieToken}; nexus_csrf=test-csrf`, "Bearer invalid"));
      expect(response.status).toBe(201);
      const stored = await rows(db);
      expect(stored).toHaveLength(1);
      expect(stored[0]?.actor_name).toBe("signed-in-human");
      expect(stored[0]?.actor_session_id).toBe("s_human");
      expect(JSON.parse(String(stored[0]?.scopes_json))).toEqual(scopes);
    } finally { db.close(); }
  });

  it("invalid cookie can still use a valid explicit bearer, without acquiring local authority", async () => {
    const db = createClient({ url: ":memory:" });
    await initSchema(db);
    try {
      const admin = await issueOperatorBearerToken({ name: "explicit-admin", scopes: ["admin:*"] }, { db, now });
      const reader = await issueOperatorBearerToken({ name: "reader", scopes }, { db, now });
      const dispatch = makeDispatch({ db: async () => db, authMode: "local", now });
      const denied = await dispatch(request("/api/v1/auth/tokens", "nexus_human=bad", `Bearer ${reader.accessToken}`));
      expect(denied.status).toBe(403);
      expect(await rows(db)).toHaveLength(2);
      const accepted = await dispatch(request("/api/v1/auth/tokens", "nexus_human=bad", `Bearer ${admin.accessToken}`));
      expect(accepted.status).toBe(201);
      const issued = await accepted.json() as { tokenId: string };
      expect((await rows(db)).find(row => row.token_id === issued.tokenId)?.actor_name).toBe("explicit-admin");
    } finally { db.close(); }
  });

  it("requires verified local daemon token to mint scoped tokens, removes legacy operator-token, and fails closed on invalid cookies", async () => {
    const db = createClient({ url: ":memory:" });
    await initSchema(db);
    try {
      const local = makeDispatch({
        db: async () => db,
        authMode: "local",
        verifyLocalOperatorToken: async (token) => token === "nx_op_test_mint",
        now,
      });
      expect((await local(request("/api/v1/auth/operator-token", undefined, undefined, "POST", { name: "operator", scopes }))).status).toBe(401);
      expect((await local(new Request("http://localhost/api/v1/auth/operator-token", {
        method: "POST",
        headers: { "content-type": "application/json", "x-nexus-operator-token": "nx_op_test_mint" },
        body: JSON.stringify({ name: "operator", scopes }),
      }))).status).toBe(404);
      expect((await local(request("/api/v1/auth/tokens", "unrelated=ok", undefined, "POST", { name: "operator", scopes }))).status).toBe(401);
      const minted = await local(new Request("http://localhost/api/v1/auth/tokens", {
        method: "POST",
        headers: { "content-type": "application/json", "x-nexus-operator-token": "nx_op_test_mint" },
        body: JSON.stringify({ name: "operator", scopes }),
      }));
      expect(minted.status).toBe(201);
      const token = await minted.json() as { refreshToken: string };
      const remote = makeDispatch({
        db: async () => db,
        authMode: "remote",
        verifyLocalOperatorToken: async (tok) => tok === "nx_op_test_mint",
        now,
      });
      expect((await remote(new Request("http://localhost/api/v1/auth/tokens", {
        method: "POST",
        headers: { "content-type": "application/json", "x-nexus-operator-token": "nx_op_test_mint" },
        body: JSON.stringify({ name: "operator", scopes }),
      }))).status).toBe(401);
      const refresh = await remote(request("/api/v1/auth/tokens/refresh", undefined, undefined, "POST", { refreshToken: token.refreshToken }));
      expect(refresh.status).toBe(201);
      expect((await refresh.json() as { scopes: string[] }).scopes).toEqual(scopes);
      expect((await local(new Request("http://localhost/api/v1/whoami", { headers: { cookie: "nexus_human=invalid" } }))).status).toBe(401);
    } finally { db.close(); }
  });
});
