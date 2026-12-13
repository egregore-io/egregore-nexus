import { createClient } from "@libsql/client";
import { afterEach, describe, expect, it } from "vitest";

import { initSchema } from "@server/conversation/store";
import { migrateGatewayStore } from "@server/store/migrations";
import { issueOperatorBearerToken } from "@server/identity/bearer";
import { makeDispatch } from "./$";

const BOT = "xoxb-SENTINEL-bot-4f2a";
const APP = "xapp-SENTINEL-app-9c1d";

afterEach(() => {
  delete process.env.SLACK_BOT_TOKEN;
  delete process.env.SLACK_APP_TOKEN;
});

async function setup(authMode: "local" | "remote") {
  const db = createClient({ url: ":memory:" });
  await initSchema(db);
  await migrateGatewayStore(db);
  const dispatch = makeDispatch({ db: async () => db, canonicalDb: () => db, authMode, now: () => 1000 });
  const op = await issueOperatorBearerToken({ name: "owner", scopes: ["admin:*"] }, { db, now: () => 1000 });
  const defaultHeaders: Record<string, string> = authMode === "local" ? { authorization: `Bearer ${op.accessToken}` } : {};
  const call = (method: string, path: string, body?: unknown, headers: Record<string, string> = {}) =>
    dispatch(new Request(`http://localhost/api/v1${path}`, {
      method,
      headers: { ...defaultHeaders, ...(body === undefined ? {} : { "content-type": "application/json" }), ...headers },
      body: body === undefined ? undefined : JSON.stringify(body),
    }));
  return { db, call };
}

describe("IM admin REST (local human operator only)", () => {
  it("creates a relay account without SecretStore, rejects inline tokens, links the operator and maps a room", async () => {
    const { db, call } = await setup("local");
    // Inline plaintext tokens in config (top-level, mixed-case, nested, array) are refused so secrets never land in gateway.db.
    for (const badConfig of [
      { botToken: BOT },
      { BotToken: BOT },
      { nested: { botToken: BOT } },
      { items: [{ apiKey: "sk-SENTINEL" }] },
    ]) {
      const inlineRefused = await call("POST", "/admin/im/accounts", {
        accountId: "slack-bad", adapter: "slack", provider: "slack", agentId: "nexus-slack-relay", agentName: "nexus",
        mode: "relay", config: badConfig,
      });
      expect(inlineRefused.status).toBe(400);
    }

    const created = await call("POST", "/admin/im/accounts", {
      accountId: "slack", adapter: "slack", provider: "slack", agentId: "nexus-slack-relay", agentName: "nexus",
      mode: "relay", config: { mirrorThreads: true },
    });
    expect(created.status).toBe(201);
    process.env.SLACK_BOT_TOKEN = BOT;
    process.env.SLACK_APP_TOKEN = APP;

    const enabled = await call("POST", "/admin/im/accounts/slack/enable");
    expect(enabled.status).toBe(200);
    const list = await call("GET", "/admin/im/accounts");
    const listText = await list.text();
    expect(JSON.parse(listText).accounts[0]).toMatchObject({ accountId: "slack", enabled: true, hasSession: true, mode: "relay" });
    expect(JSON.parse(listText).accounts[0].secretKey).toBeUndefined();

    expect((await call("POST", "/admin/im/links", { provider: "slack", imUserId: "U_OWNER", operator: true })).status).toBe(201);
    expect((await call("POST", "/admin/im/links", { provider: "slack", imUserId: "U_X" })).status).toBe(400);
    expect((await call("POST", "/admin/im/rooms", { provider: "slack", roomId: "C1", threadName: "design" })).status).toBe(201);
    expect((await call("POST", "/admin/im/rooms", { provider: "slack", roomId: "C1", threadName: "other" })).status).toBe(409);
    // R4: send rules on subjects the outbound path cannot witness are refused, with no row written.
    for (const subject of ["principal:p_x", "im:slack:U1"]) {
      const refused = await call("POST", "/admin/im/policy", { subject, resource: "im:slack/*", action: "send", effect: "deny" });
      expect(refused.status, subject).toBe(400);
    }
    expect((await db.execute("SELECT COUNT(*) AS n FROM im_policy")).rows[0]!.n).toBe(0);
    expect((await call("POST", "/admin/im/policy", { subject: "agent:nimbus", resource: "im:slack/*", action: "send", effect: "deny" })).status).toBe(201);
    expect((await call("POST", "/admin/im/policy", { subject: "principal:p_x", resource: "im:slack/*", action: "deliver", effect: "deny" })).status).toBe(201);

    // Nothing anywhere in the DB or any response carries a credential.
    const dump = JSON.stringify([
      (await db.execute("SELECT * FROM im_accounts")).rows,
      (await db.execute("SELECT * FROM logs")).rows,
    ]);
    for (const text of [dump, listText]) {
      expect(text).not.toContain(BOT);
      expect(text).not.toContain(APP);
    }

    expect((await call("DELETE", "/admin/im/accounts/slack")).status).toBe(200);
  });

  it("refuses a caller without admin:* (remote bearer) on every IM admin route", async () => {
    const { db, call } = await setup("remote");
    const reader = await issueOperatorBearerToken({ name: "reader", scopes: ["message:read"] }, { db, now: () => 1000 });
    const auth = { authorization: `Bearer ${reader.accessToken}` };
    for (const [method, path, body] of [
      ["GET", "/admin/im/accounts"],
      ["POST", "/admin/im/links", { provider: "slack", imUserId: "U_OWNER", operator: true }],
      ["POST", "/admin/im/rooms", { provider: "slack", roomId: "C1", threadName: "design" }],
      ["GET", "/admin/im/policy"],
    ] as const) {
      const response = await call(method, path, body, auth);
      expect(response.status, `${method} ${path}`).toBe(403);
    }
  });
});
