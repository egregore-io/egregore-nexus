// T-921 Gateway thin pass-through routes for Nexus-owned MCP grants (`/api/v1/mcp/grants*`):
// - Strictly local human operator only at both edge and handler (rejects unauthenticated,
//   Agent tier, local Admin-tier agent, and remote human/agent Admin).
// - Forwards directly to Nexus daemon command intents (`mcp_hub.*`) with zero access logic
//   in Gateway.
import { createClient, type Client } from "@libsql/client";
import { afterEach, describe, expect, it, vi } from "vitest";

import { initSchema } from "@server/conversation/store";
import { issueBearerToken } from "@server/identity/bearer";
import type { CommandIntentSender, GatewayCallerIdentity } from "@server/api/http";
import { COMMAND_KINDS } from "@server/command/ingress";
import { Kind, Locality, Tier } from "@shared/types";
import { makeDispatch as makeApiDispatch } from "../../routes/api/v1/$";

const NOW = 1_000_000;
const OPERATOR: GatewayCallerIdentity = {
  name: "earl",
  project: "Nexus",
  kind: Kind.Human,
  locality: Locality.Local,
  tier: Tier.Admin,
  credentialFacet: "human",
  scopes: ["admin:*"],
};
const AGENT: GatewayCallerIdentity = {
  name: "alice",
  project: "Nexus",
  kind: Kind.Agent,
  locality: Locality.Local,
  tier: Tier.Agent,
  credentialFacet: "machine",
  scopes: ["message:send", "mcp:call"],
  agentId: "a_alice",
  sessionId: "s_alice",
};
const LOCAL_ADMIN_AGENT: GatewayCallerIdentity = {
  name: "boss-agent",
  project: "Nexus",
  kind: Kind.Agent,
  locality: Locality.Local,
  tier: Tier.Admin,
  credentialFacet: "machine",
  scopes: ["admin:*"],
  agentId: "a_boss",
  sessionId: "s_boss",
};
const REMOTE_ADMIN: GatewayCallerIdentity = {
  name: "remote-op",
  project: "Nexus",
  kind: Kind.Human,
  locality: Locality.External,
  tier: Tier.Admin,
  credentialFacet: "human",
  scopes: ["admin:*"],
};

const GRANT_ROUTES: Array<[string, string, unknown?]> = [
  ["GET", "/mcp/grants"],
  ["POST", "/mcp/grants/grant", { agent: "alice", target: "playwright" }],
  ["POST", "/mcp/grants/revoke", { agent: "alice", target: "playwright/browser_click" }],
  ["POST", "/mcp/grants/reset", { agent: "alice" }],
  ["GET", "/mcp/grants/effective?agent=alice"],
  ["GET", "/mcp/grants/audit?limit=10"],
];

let dbs: Client[] = [];
afterEach(() => {
  for (const db of dbs) db.close();
  dbs = [];
});

async function fixture() {
  const db = createClient({ url: ":memory:" });
  dbs.push(db);
  await initSchema(db);
  const submit = vi.fn(async (kind: string, payload: unknown) => ({ ok: true, kind, payload }));
  const commands: CommandIntentSender = {
    submit: submit as unknown as CommandIntentSender["submit"],
  };
  let seq = 0;
  async function token(actor: GatewayCallerIdentity): Promise<string> {
    const issued = await issueBearerToken(
      { actor, scopes: actor.scopes ?? [], ttlMs: 600_000 },
      { db, now: () => NOW, genId: () => `tg${++seq}`, randomSecret: (p) => `${p}_sec_${++seq}` },
    );
    return issued.accessToken;
  }
  const dispatch = makeApiDispatch({
    db: async () => db,
    now: () => NOW,
    authMode: "remote",
    commands,
    canonicalDb: () => db,
  });
  async function rest(method: string, path: string, bearer?: string, body?: unknown) {
    const headers: Record<string, string> = {};
    if (bearer) headers.authorization = `Bearer ${bearer}`;
    if (body !== undefined) headers["content-type"] = "application/json";
    const req = new Request(`http://127.0.0.1/api/v1${path}`, {
      method,
      headers,
      ...(body !== undefined ? { body: JSON.stringify(body) } : {}),
    });
    const res = await dispatch(req);
    return { status: res.status, body: await res.json().catch(() => null) };
  }
  return { rest, token, submit };
}

describe("/api/v1/mcp/grants thin Nexus pass-through (T-921)", () => {
  it("forbids unauthenticated, agent and remote Admin on all six routes", async () => {
    const f = await fixture();
    const agentTok = await f.token(AGENT);
    const remoteTok = await f.token(REMOTE_ADMIN);

    for (const [method, path, body] of GRANT_ROUTES) {
      expect((await f.rest(method, path, undefined, body)).status).toBe(401);
      expect((await f.rest(method, path, agentTok, body)).status).toBe(403);
      expect((await f.rest(method, path, remoteTok, body)).status).toBe(403);
    }
    expect(f.submit).not.toHaveBeenCalled();
  });

  it("T-1296: forwards all six routes for a privileged agent (local Admin-tier agent, own credential)", async () => {
    const f = await fixture();
    const adminAgentTok = await f.token(LOCAL_ADMIN_AGENT);
    for (const [method, path, body] of GRANT_ROUTES) {
      expect((await f.rest(method, path, adminAgentTok, body)).status, `${method} ${path}`).toBe(200);
    }
    expect(f.submit).toHaveBeenCalledTimes(GRANT_ROUTES.length);
  });

  it("forwards all six routes for a local human operator to Nexus daemon command kinds", async () => {
    const f = await fixture();
    const op = await f.token(OPERATOR);

    const list = await f.rest("GET", "/mcp/grants?agent=alice&provider=playwright", op);
    expect(list.status).toBe(200);
    expect(list.body).toEqual({
      ok: true,
      kind: COMMAND_KINDS.mcpHubList,
      payload: { agent: "alice", provider: "playwright" },
    });

    const grant = await f.rest("POST", "/mcp/grants/grant", op, {
      agent: "alice",
      target: "playwright/browser_click",
      note: "approved",
      expectedRevision: 1,
    });
    expect(grant.status).toBe(200);
    expect(grant.body).toEqual({
      ok: true,
      kind: COMMAND_KINDS.mcpHubGrant,
      payload: {
        agent: "alice",
        target: "playwright/browser_click",
        note: "approved",
        expectedRevision: 1,
      },
    });

    const revoke = await f.rest("POST", "/mcp/grants/revoke", op, {
      agent: "alice",
      target: "playwright",
    });
    expect(revoke.status).toBe(200);
    expect(revoke.body.kind).toBe(COMMAND_KINDS.mcpHubRevoke);

    const reset = await f.rest("POST", "/mcp/grants/reset", op, { agent: "alice" });
    expect(reset.status).toBe(200);
    expect(reset.body.kind).toBe(COMMAND_KINDS.mcpHubReset);

    const eff = await f.rest("GET", "/mcp/grants/effective?agent=alice", op);
    expect(eff.status).toBe(200);
    expect(eff.body).toEqual({
      ok: true,
      kind: COMMAND_KINDS.mcpHubEffective,
      payload: { agent: "alice" },
    });

    const audit = await f.rest("GET", "/mcp/grants/audit?limit=25", op);
    expect(audit.status).toBe(200);
    expect(audit.body).toEqual({
      ok: true,
      kind: COMMAND_KINDS.mcpHubAudit,
      payload: { limit: 25 },
    });

    // Strict validation negatives.
    expect((await f.rest("POST", "/mcp/grants/grant", op, { agent: "alice", target: "playwright", extra: 1 })).status).toBe(400);
    expect((await f.rest("GET", "/mcp/grants/effective", op)).status).toBe(400);
    expect((await f.rest("GET", "/mcp/grants/audit?limit=201", op)).status).toBe(400);
  });
});
