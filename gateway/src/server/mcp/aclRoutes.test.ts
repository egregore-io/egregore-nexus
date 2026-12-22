// Grants Slice 2: Gateway MCP Hub-authority consolidation, retired `/api/v1/mcp/acl*` policy
// routes (`410 Gone`), live Hub `grants.check` enforcement on `/api/mcp` and `/api/v1/mcp/providers`,
// denial/audit log continuity, and `gateway_mcp_acl` -> Hub migration parity.
import { createClient, type Client } from "@libsql/client";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { initSchema } from "@server/conversation/store";
import { issueBearerToken } from "@server/identity/bearer";
import type { CommandIntentSender, GatewayCallerIdentity } from "@server/api/http";
import { COMMAND_KINDS } from "@server/command/ingress";
import { Kind, Locality, Tier } from "@shared/types";
import { makeMcpDispatch } from "../../routes/api/mcp";
import { makeDispatch as makeApiDispatch } from "../../routes/api/v1/$";
import { createMcpHubClient } from "./hubClient";
import {
  clearLocalHubGrantCacheForTests,
  setLocalHubRetryDelaysForTests,
} from "./http";
import { DEFAULT_MCP_ACL } from "./acl";
import { FakeMcpHub } from "./test-fixtures/fakeMcpHub";

const NOW = 1_000_000;
const ALICE: GatewayCallerIdentity = {
  name: "alice", project: "default", kind: Kind.Agent, tier: Tier.Agent, credentialFacet: "machine",
  scopes: ["message:send", "mcp:call", "mcp:provide", "search:read"], agentId: "a_alice", sessionId: "s_alice",
};
const OPERATOR: GatewayCallerIdentity = {
  name: "operator", project: "default", kind: Kind.Human, tier: Tier.Admin, credentialFacet: "human", scopes: ["admin:*"],
};
const REMOTE: GatewayCallerIdentity = {
  name: "far", project: "default", kind: Kind.Agent, locality: Locality.External, tier: Tier.Admin,
  credentialFacet: "remote-mcp", scopes: ["admin:*"], agentId: "a_far", sessionId: "s_far",
};
const REMOTE_ADMIN: GatewayCallerIdentity = {
  name: "remote-op", project: "default", kind: Kind.Human, locality: Locality.External, tier: Tier.Admin,
  credentialFacet: "human", scopes: ["admin:*"],
};
const LOCAL_ADMIN_AGENT: GatewayCallerIdentity = {
  name: "boss-agent", project: "default", kind: Kind.Agent, locality: Locality.Local, tier: Tier.Admin,
  credentialFacet: "machine", scopes: ["admin:*"], agentId: "a_boss", sessionId: "s_boss",
};

const RETIRED_ACL_POLICY_ROUTES: Array<[string, string, unknown?]> = [
  ["GET", "/mcp/acl"],
  ["PUT", "/mcp/acl", { expectedRevision: 0, acl: DEFAULT_MCP_ACL }],
  ["GET", "/mcp/acl/effective?subject=agent:a_alice"],
  ["POST", "/mcp/acl/preview", { acl: DEFAULT_MCP_ACL }],
];
const ALL_ACL_ROUTES: Array<[string, string, unknown?]> = [
  ...RETIRED_ACL_POLICY_ROUTES,
  ["GET", "/mcp/acl/audit"],
  ["GET", "/mcp/acl/denials"],
];

let dbs: Client[] = [];
beforeEach(() => {
  clearLocalHubGrantCacheForTests();
  setLocalHubRetryDelaysForTests([1, 2]);
});
afterEach(() => {
  clearLocalHubGrantCacheForTests();
  setLocalHubRetryDelaysForTests(undefined);
  for (const db of dbs) db.close();
  dbs = [];
});

async function fixture(opts: { commands?: CommandIntentSender } = {}) {
  const db = createClient({ url: ":memory:" });
  dbs.push(db);
  await initSchema(db);
  const hub = new FakeMcpHub();
  const mcpHub = createMcpHubClient({
    resolveEndpoint: async () => hub.endpoint(),
    fetch: hub.fetch as typeof fetch,
    ipcCall: hub.ipcCall,
  });
  let seq = 0;
  async function token(actor: GatewayCallerIdentity, scopes = actor.scopes ?? []): Promise<string> {
    const issued = await issueBearerToken(
      { actor, scopes, ttlMs: 600_000 },
      { db, now: () => NOW, genId: () => `t${++seq}`, randomSecret: (p) => `${p}_secret_${++seq}` },
    );
    return issued.accessToken;
  }
  const api = makeApiDispatch({
    db: async () => db,
    now: () => NOW,
    mcpHub: () => mcpHub,
    ...(opts.commands ? { commands: opts.commands, canonicalDb: () => db } : { canonicalDb: () => db }),
  });
  const mcp = makeMcpDispatch({
    db: async () => db,
    messagePost: { send: vi.fn(async () => ({ messageId: "m_1", fanout: 1 })) },
    now: () => NOW,
    mcpHub: () => mcpHub,
  });

  async function rest(method: string, path: string, bearer: string, body?: unknown) {
    const res = await api(new Request(`http://localhost/api/v1${path}`, {
      method,
      headers: { authorization: `Bearer ${bearer}`, "content-type": "application/json" },
      ...(body !== undefined ? { body: JSON.stringify(body) } : {}),
    }));
    const text = await res.text();
    return { status: res.status, body: text ? JSON.parse(text) : null };
  }
  let rpcId = 0;
  async function rpc(bearer: string, method: string, params?: unknown) {
    const res = await mcp(new Request("http://localhost/api/mcp", {
      method: "POST",
      headers: { authorization: `Bearer ${bearer}`, "content-type": "application/json" },
      body: JSON.stringify({ jsonrpc: "2.0", id: ++rpcId, method, params }),
    }));
    return res.json() as Promise<{
      result?: { tools?: Array<{ name: string }>; isError?: boolean; content?: Array<{ text: string }> };
      error?: { code: number; message?: string };
    }>;
  }
  return { db, hub, mcpHub, token, rest, rpc };
}

describe("Retired /api/v1/mcp/acl* policy routes & live Hub grant consolidation", () => {
  it("returns 410 Gone (mcp_acl_retired) for policy routes to operators while preserving auth checks and read-only audit/denials", async () => {
    const f = await fixture();
    const opTok = await f.token(OPERATOR);
    const aliceTok = await f.token(ALICE);
    const remoteAdminTok = await f.token(REMOTE_ADMIN);
    const privAgentTok = await f.token(LOCAL_ADMIN_AGENT);

    // Non-operators and remote admins are still refused (403).
    for (const [method, path, body] of ALL_ACL_ROUTES) {
      expect((await f.rest(method, path, aliceTok, body)).status).toBe(403);
      expect((await f.rest(method, path, remoteAdminTok, body)).status).toBe(403);
    }

    // Operators and privileged agents get 410 Gone on retired policy endpoints.
    for (const [method, path, body] of RETIRED_ACL_POLICY_ROUTES) {
      const opRes = await f.rest(method, path, opTok, body);
      expect(opRes.status).toBe(410);
      expect(opRes.body).toMatchObject({ error: { code: "mcp_acl_retired" } });

      const privRes = await f.rest(method, path, privAgentTok, body);
      expect(privRes.status).toBe(410);
      expect(privRes.body).toMatchObject({ error: { code: "mcp_acl_retired" } });
    }

    // Audit and denial logs remain readable by operators.
    expect((await f.rest("GET", "/mcp/acl/audit", opTok)).status).toBe(200);
    expect((await f.rest("GET", "/mcp/acl/denials", opTok)).status).toBe(200);
  });

  it("enforces Hub grants on /api/mcp (bus + hub tools) and /api/v1/mcp/providers/* and records denials", async () => {
    const f = await fixture();
    const opTok = await f.token(OPERATOR);
    const aliceTok = await f.token(ALICE);
    const remoteTok = await f.token(REMOTE);

    // Operator registers provider `demo`.
    const reg = await f.rest("POST", "/mcp/providers", opTok, {
      providerId: "demo",
      displayName: "Demo",
      tools: [
        { id: "echo", description: "echo", inputSchema: { type: "object" } },
        { id: "write", description: "write", inputSchema: { type: "object" } },
      ],
    });
    expect(reg.status).toBe(200);

    // Deny demo/write and nexus_bus/publish for Alice in Hub.
    f.hub.grantRules.push(
      { agentId: "a_alice", target: "demo/write", effect: "deny" },
      { agentId: "a_alice", target: "nexus_bus/publish", effect: "deny" },
    );

    const list = await f.rpc(aliceTok, "tools/list");
    expect(list.result?.tools?.map((t) => t.name)).toEqual(["dm", "post", "reply", "demo__echo"]);

    const deniedHub = await f.rpc(aliceTok, "tools/call", { name: "demo__write", arguments: {} });
    expect(deniedHub.result?.isError).toBe(true);

    const deniedBus = await f.rpc(aliceTok, "tools/call", { name: "publish", arguments: { topic: "t", message: "x" } });
    expect(deniedBus.result?.isError).toBe(true);

    // Remote caller without explicit Hub grant is denied provider registration and /api/mcp calls.
    const remoteReg = await f.rest("POST", "/mcp/providers", remoteTok, {
      providerId: "remote_p",
      displayName: "Remote",
      tools: [],
    });
    expect(remoteReg.status).toBe(403);

    const denials = await f.rest("GET", "/mcp/acl/denials", opTok);
    expect(denials.status).toBe(200);
    const resources = (denials.body.entries as Array<{ resource: string }>).map((e) => e.resource);
    expect(resources).toContain("demo__write");
    expect(resources).toContain("nexus_bus__publish");
    expect(resources).toContain("remote_p");
  });

  it("carries persisted legacy gateway_mcp_acl grants into Hub on POST /api/v1/mcp/grants/migrate-authority", async () => {
    const submit = vi.fn(async (_kind: string, payload: unknown) => ({
      revision: 3,
      parityOk: true,
      importedCount: 2,
      payload,
    }));
    const commands: CommandIntentSender = {
      submit: submit as unknown as CommandIntentSender["submit"],
    };
    const f = await fixture({ commands });
    const opTok = await f.token(OPERATOR);

    // Seed an upgraded DB containing a pre-retirement `gateway_mcp_acl` table + identity views.
    await f.db.execute(`
      CREATE TABLE gateway_mcp_acl (
        id BIGINT PRIMARY KEY,
        revision BIGINT NOT NULL,
        doc_json TEXT NOT NULL,
        updated_at BIGINT NOT NULL,
        updated_by TEXT NOT NULL
      )
    `);
    await f.db.execute(`
      CREATE TABLE IF NOT EXISTS identities_directory_v1 (
        agent_id TEXT PRIMARY KEY,
        name TEXT,
        tier TEXT NOT NULL,
        status TEXT,
        active_session_id TEXT,
        updated_at BIGINT
      )
    `);
    await f.db.execute(`
      CREATE TABLE IF NOT EXISTS identities_metadata_v1 (
        agent_id TEXT PRIMARY KEY,
        metadata_json TEXT NOT NULL,
        revision BIGINT NOT NULL,
        updated_at BIGINT NOT NULL
      )
    `);
    await f.db.execute(`
      INSERT INTO identities_directory_v1 (agent_id, name, tier, status, active_session_id, updated_at)
      VALUES ('a_alice', 'alice', 'agent', 'online', NULL, 1)
    `);
    await f.db.execute(`
      INSERT INTO identities_metadata_v1 (agent_id, metadata_json, revision, updated_at)
      VALUES ('a_alice', '{"role":"builder"}', 1, 1)
    `);
    await f.db.execute({
      sql: "INSERT INTO gateway_mcp_acl VALUES (1, 4, ?, 100, 'h_owner')",
      args: [
        JSON.stringify({
          version: 1,
          groups: {},
          entries: [
            { subject: "role:builder", resource: "playwright", actions: ["list", "call"] },
            { subject: "agent:a_alice", resource: "chrome_devtools__eval", actions: ["call"], effect: "deny" },
          ],
        }),
      ],
    });

    const res = await f.rest("POST", "/mcp/grants/migrate-authority", opTok, {
      externalGrants: [{ agent: "a_bravo", target: "memory", effect: "allow", source: "role:qa" }],
    });
    expect(res.status).toBe(200);
    expect(submit).toHaveBeenCalledWith(
      COMMAND_KINDS.mcpHubMigrateAuthority,
      {
        externalGrants: [
          { agent: "a_bravo", target: "memory", effect: "allow", source: "role:qa" },
          { agent: "a_alice", target: "chrome_devtools/eval", effect: "deny", source: "gateway_mcp_acl" },
          { agent: "a_alice", target: "playwright", effect: "allow", source: "gateway_mcp_acl" },
        ],
      },
      expect.objectContaining({ name: "operator" }),
    );
  });
});
