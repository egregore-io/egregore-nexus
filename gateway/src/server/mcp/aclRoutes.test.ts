// MCP ACL enforcement and API through the real REST and /api/mcp dispatch, bearer tokens and
// the Gateway DB store created by the real migrations.
import { createClient, type Client } from "@libsql/client";
import { afterEach, describe, expect, it, vi } from "vitest";

import { initSchema } from "@server/conversation/store";
import { issueBearerToken } from "@server/identity/bearer";
import { GatewayError, type ApiDeps, type CommandIntentSender, type GatewayCallerIdentity } from "@server/api/http";
import { handle } from "@server/api/router";
import { Kind, Locality, Tier } from "@shared/types";
import { makeMcpDispatch } from "../../routes/api/mcp";
import { makeDispatch as makeApiDispatch } from "../../routes/api/v1/$";
import { createMcpHubClient } from "./hubClient";
import { DEFAULT_MCP_ACL, createMemoryMcpAclStore, type McpAclDocument } from "./acl";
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

/** A remote (External) human Admin Principal holding admin:*: not a local operator. */
const REMOTE_ADMIN: GatewayCallerIdentity = {
  name: "remote-op", project: "default", kind: Kind.Human, locality: Locality.External, tier: Tier.Admin,
  credentialFacet: "human", scopes: ["admin:*"],
};
/** A local agent raised to Admin tier with admin:*: still not an operator. */
const LOCAL_ADMIN_AGENT: GatewayCallerIdentity = {
  name: "boss-agent", project: "default", kind: Kind.Agent, locality: Locality.Local, tier: Tier.Admin,
  credentialFacet: "machine", scopes: ["admin:*"], agentId: "a_boss", sessionId: "s_boss",
};
const ACL_ROUTES: Array<[string, string, unknown?]> = [
  ["GET", "/mcp/acl"],
  ["PUT", "/mcp/acl", { expectedRevision: 0, acl: DEFAULT_MCP_ACL }],
  ["GET", "/mcp/acl/effective?subject=agent:a_alice"],
  ["POST", "/mcp/acl/preview", { acl: DEFAULT_MCP_ACL }],
  ["GET", "/mcp/acl/audit"],
  ["GET", "/mcp/acl/denials"],
];

let dbs: Client[] = [];
afterEach(() => {
  for (const db of dbs) db.close();
  dbs = [];
});

async function fixture(opts: { commands?: CommandIntentSender } = {}) {
  const db = createClient({ url: ":memory:" });
  dbs.push(db);
  await initSchema(db);
  const hub = new FakeMcpHub();
  const mcpHub = createMcpHubClient({ resolveEndpoint: async () => hub.endpoint(), fetch: hub.fetch as typeof fetch });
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
    ...(opts.commands ? { commands: opts.commands, canonicalDb: () => db } : {}),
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
    return res.json() as Promise<{ result?: { tools?: Array<{ name: string }>; isError?: boolean; content?: Array<{ text: string }> }; error?: { code: number } }>;
  }
  async function hubToolNames(bearer: string) {
    const listed = await rpc(bearer, "tools/list");
    return listed.result!.tools!.map((t) => t.name).filter((n) => n.includes("__"));
  }
  async function putAcl(opToken: string, acl: McpAclDocument) {
    const current = await rest("GET", "/mcp/acl", opToken);
    const res = await rest("PUT", "/mcp/acl", opToken, { expectedRevision: current.body.revision, acl });
    expect(res.status).toBe(200);
    return res;
  }
  async function setRole(agentId: string, role: unknown) {
    await db.execute({
      sql: `INSERT INTO agent_metadata (agent_id, metadata_json, revision, updated_at) VALUES (?, ?, 1, 1)
            ON CONFLICT(agent_id) DO UPDATE SET metadata_json = excluded.metadata_json`,
      args: [agentId, JSON.stringify({ role })],
    });
  }
  const register = (bearer: string, providerId: string, tools = ["echo", "fail"]) =>
    rest("POST", "/mcp/providers", bearer, {
      providerId, displayName: providerId,
      tools: tools.map((id) => ({ id, description: id, inputSchema: { type: "object" } })),
    });
  return { db, hub, token, rest, rpc, hubToolNames, putAcl, setRole, register };
}

const withDefault = (...entries: McpAclDocument["entries"]): McpAclDocument => ({
  version: 1, groups: {}, entries: [...DEFAULT_MCP_ACL.entries, ...entries],
});

describe("default ACL through real dispatch", () => {
  it("a local agent lists and calls hub tools but may not provide; the operator may", async () => {
    const f = await fixture();
    const alice = await f.token(ALICE);
    const op = await f.token(OPERATOR);

    const refused = await f.register(alice, "demo");
    expect(refused.status).toBe(403);
    expect(refused.body.error.message).toBe("not allowed to provide 'demo'");
    expect(f.hub.calls).toHaveLength(0);

    expect((await f.register(op, "demo")).status).toBe(200);
    expect(await f.hubToolNames(alice)).toEqual(["demo__echo", "demo__fail"]);
    const call = await f.rpc(alice, "tools/call", { name: "demo__echo", arguments: { x: 1 } });
    expect(call.result?.isError).toBe(false);

    const denials = await f.rest("GET", "/mcp/acl/denials", op);
    expect(denials.body.entries).toEqual([{
      at: NOW, subject: "agent:a_alice", resource: "demo", action: "provide", reason: "acl", decidedBy: null,
    }]);
  });

  it("a remote Principal with admin:* gets nothing by default, then exactly the tool an explicit entry grants", async () => {
    const f = await fixture();
    const op = await f.token(OPERATOR);
    const remote = await f.token(REMOTE);
    await f.register(op, "demo");

    expect(await f.hubToolNames(remote)).toEqual([]);
    const issued = f.hub.issued.length;
    const call = await f.rpc(remote, "tools/call", { name: "demo__echo", arguments: {} });
    expect(call.result).toMatchObject({ isError: true, content: [{ text: "not allowed to call demo__echo" }] });
    expect(f.hub.issued.length).toBe(issued);
    expect((await f.register(remote, "far")).status).toBe(403);

    await f.putAcl(op, withDefault({ subject: "agent:a_far", resource: "demo__echo", actions: ["list", "call"] }));
    expect(await f.hubToolNames(remote)).toEqual(["demo__echo"]);
    expect((await f.rpc(remote, "tools/call", { name: "demo__echo", arguments: {} })).result?.isError).toBe(false);
    expect((await f.rpc(remote, "tools/call", { name: "demo__fail", arguments: {} })).result?.isError).toBe(true);
  });
});

describe("ACL edits take effect on the next request", () => {
  it("a provide grant on demo lets the agent register demo but not other", async () => {
    const f = await fixture();
    const alice = await f.token(ALICE);
    const op = await f.token(OPERATOR);
    await f.putAcl(op, withDefault({ subject: "agent:a_alice", resource: "demo", actions: ["provide"] }));
    expect((await f.register(alice, "demo")).status).toBe(200);
    expect((await f.register(alice, "other")).status).toBe(403);
    expect((await f.rest("POST", "/mcp/providers/demo/heartbeat", alice, {})).status).toBe(200);
  });

  it("call on demo__echo only: list shows only it and demo__fail is refused before any hub contact", async () => {
    const f = await fixture();
    const alice = await f.token(ALICE);
    const op = await f.token(OPERATOR);
    await f.register(op, "demo");
    await f.putAcl(op, {
      version: 1, groups: {},
      entries: [
        { subject: "group:@operators", resource: "*", actions: ["list", "call", "provide"] },
        { subject: "agent:a_alice", resource: "demo__echo", actions: ["list", "call"] },
      ],
    });
    expect(await f.hubToolNames(alice)).toEqual(["demo__echo"]);
    const hubCalls = f.hub.calls.length;
    const issued = f.hub.issued.length;
    const refused = await f.rpc(alice, "tools/call", { name: "demo__fail", arguments: {} });
    expect(refused.result).toMatchObject({ isError: true, content: [{ text: "not allowed to call demo__fail" }] });
    expect(f.hub.calls.length).toBe(hubCalls);
    expect(f.hub.issued.length).toBe(issued);
    const denials = await f.rest("GET", "/mcp/acl/denials?subject=agent:a_alice", op);
    expect(denials.body.entries[0]).toMatchObject({ resource: "demo__fail", action: "call", reason: "acl", decidedBy: null });
  });

  it("a narrow search:read token stays refused even when the ACL allows its agent; refusals log reason scope", async () => {
    const f = await fixture();
    const op = await f.token(OPERATOR);
    await f.register(op, "demo");
    await f.putAcl(op, withDefault({ subject: "agent:a_alice", resource: "*", actions: ["list", "call", "provide"] }));
    const narrow = await f.token(ALICE, ["search:read"]);
    expect((await f.register(narrow, "mine")).status).toBe(403);
    expect(await f.hubToolNames(narrow)).toEqual([]);
    const call = await f.rpc(narrow, "tools/call", { name: "demo__echo", arguments: {} });
    expect(call.result).toMatchObject({ isError: true, content: [{ text: "missing required scope: mcp:call" }] });
    const denials = await f.rest("GET", "/mcp/acl/denials?subject=agent:a_alice", op);
    expect(denials.body.entries.map((d: { reason: string; resource: string }) => [d.reason, d.resource]))
      .toEqual([["scope", "demo__echo"], ["scope", "mine"]]);
  });

  it("ownership refusals are logged with reason owner", async () => {
    const f = await fixture();
    const alice = await f.token(ALICE);
    const op = await f.token(OPERATOR);
    await f.putAcl(op, withDefault({ subject: "group:@local-agents", resource: "*", actions: ["provide"] }));
    await f.register(op, "demo");
    expect((await f.rest("POST", "/mcp/providers/demo/heartbeat", alice, {})).status).toBe(403);
    expect((await f.register(alice, "demo")).status).toBe(409);
    const denials = await f.rest("GET", "/mcp/acl/denials", op);
    expect(denials.body.entries.map((d: { reason: string }) => d.reason)).toEqual(["owner", "owner"]);
  });
});

describe("role-based entries", () => {
  it("a role entry grants call, and switching metadata.role changes the next request", async () => {
    const f = await fixture();
    const alice = await f.token(ALICE);
    const op = await f.token(OPERATOR);
    await f.register(op, "demo");
    await f.putAcl(op, {
      version: 1, groups: {},
      entries: [
        { subject: "group:@operators", resource: "*", actions: ["list", "call", "provide"] },
        { subject: "group:@local-agents", resource: "*", actions: ["list"] },
        { subject: "role:builder", resource: "demo__echo", actions: ["call"] },
      ],
    });
    const callEcho = async () => (await f.rpc(alice, "tools/call", { name: "demo__echo", arguments: {} })).result?.isError;
    expect(await callEcho()).toBe(true);
    await f.setRole("a_alice", "builder");
    expect(await callEcho()).toBe(false);
    await f.setRole("a_alice", "reviewer");
    expect(await callEcho()).toBe(true);
    await f.setRole("a_alice", { id: "builder" });
    expect(await callEcho()).toBe(true);
  });

  it("role allow beats the default deny for provide; a per-agent deny beats it; a remote agent gets no role access", async () => {
    const f = await fixture();
    const alice = await f.token(ALICE);
    const remote = await f.token(REMOTE);
    const op = await f.token(OPERATOR);
    await f.setRole("a_alice", "builder");
    await f.setRole("a_far", "builder");
    await f.putAcl(op, withDefault({ subject: "role:builder", resource: "*", actions: ["provide", "list", "call"] }));
    expect((await f.register(alice, "demo")).status).toBe(200);
    expect((await f.register(remote, "far")).status).toBe(403);
    expect(await f.hubToolNames(remote)).toEqual([]);

    await f.putAcl(op, withDefault(
      { subject: "role:builder", resource: "*", actions: ["provide"] },
      { subject: "agent:a_alice", resource: "other", actions: ["provide"], effect: "deny" },
    ));
    expect((await f.register(alice, "other")).status).toBe(403);
    expect((await f.register(alice, "third")).status).toBe(200);
  });
});

describe("/api/v1/mcp/acl API", () => {
  it("refuses Agent-tier callers on every ACL route", async () => {
    const f = await fixture();
    const alice = await f.token(ALICE);
    const routes: Array<[string, string, unknown?]> = [
      ["GET", "/mcp/acl"],
      ["PUT", "/mcp/acl", { expectedRevision: 0, acl: DEFAULT_MCP_ACL }],
      ["GET", "/mcp/acl/effective?subject=agent:a_alice"],
      ["POST", "/mcp/acl/preview", { acl: DEFAULT_MCP_ACL }],
      ["GET", "/mcp/acl/audit"],
      ["GET", "/mcp/acl/denials"],
    ];
    for (const [method, path, body] of routes) {
      expect({ method, path, status: (await f.rest(method, path, alice, body)).status }).toEqual({ method, path, status: 403 });
    }
    // An Admin-tier Principal without admin:* is refused too.
    const adminAgent = await f.token({ ...ALICE, tier: Tier.Admin, scopes: ["mcp:call", "mcp:provide"] });
    expect((await f.rest("GET", "/mcp/acl", adminAgent)).status).toBe(403);
  });

  it("GET serves the default; PUT bumps the revision, answers 409 on a stale revision and 400 with a path", async () => {
    const f = await fixture();
    const op = await f.token(OPERATOR);
    expect((await f.rest("GET", "/mcp/acl", op)).body).toEqual({ revision: 0, acl: DEFAULT_MCP_ACL, isDefault: true });

    const next = withDefault({ subject: "agent:a_alice", resource: "demo", actions: ["provide"], note: "demo owner" });
    const put = await f.rest("PUT", "/mcp/acl", op, { expectedRevision: 0, acl: next });
    expect(put.status).toBe(200);
    expect(put.body).toMatchObject({ revision: 1, acl: next, changes: [{ op: "add", entryIndex: 2, subject: "agent:a_alice" }] });
    expect((await f.rest("GET", "/mcp/acl", op)).body).toEqual({ revision: 1, acl: next, isDefault: false });

    const stale = await f.rest("PUT", "/mcp/acl", op, { expectedRevision: 0, acl: DEFAULT_MCP_ACL });
    expect(stale.status).toBe(409);
    expect(stale.body.error).toMatchObject({ code: "revision_conflict", currentRevision: 1 });

    const bad = await f.rest("PUT", "/mcp/acl", op, {
      expectedRevision: 1, acl: withDefault({ subject: "*", resource: "*", actions: ["call"] }),
    });
    expect(bad.status).toBe(400);
    expect(bad.body.error.message).toMatch(/acl\.entries\.2\.subject: a bare \*/);
    const unknown = await f.rest("PUT", "/mcp/acl", op, { expectedRevision: 1, acl: { ...DEFAULT_MCP_ACL, extra: true } });
    expect(unknown.status).toBe(400);

    // One audit row per successful PUT; none for the 409 or the 400s.
    const audit = await f.rest("GET", "/mcp/acl/audit", op);
    expect(audit.body.entries).toEqual([{
      revision: 1, actor: "human:local:default:operator", at: NOW,
      changes: [{ op: "add", entryIndex: 2, subject: "agent:a_alice", resource: "demo",
        actions: { from: null, to: ["provide"] }, effect: { from: null, to: "allow" } }],
    }]);
    const withDoc = await f.rest("GET", "/mcp/acl/audit?includeDoc=true&limit=1", op);
    expect(withDoc.body.entries[0].acl).toEqual(next);
    expect((await f.rest("GET", "/mcp/acl/audit?limit=501", op)).status).toBe(400);
  });

  it("effective names the deciding source per resource/action and supports the single-decision and role what-if forms", async () => {
    const f = await fixture();
    const op = await f.token(OPERATOR);
    await f.register(op, "demo");
    await f.setRole("a_alice", "builder");
    await f.putAcl(op, withDefault(
      { subject: "role:builder", resource: "demo__fail", actions: ["call"], effect: "deny" },
      { subject: "agent:a_alice", resource: "demo", actions: ["provide"] },
    ));

    const wide = await f.rest("GET", "/mcp/acl/effective?subject=agent:a_alice", op);
    expect(wide.status).toBe(200);
    expect(wide.body).toMatchObject({
      subject: "agent:a_alice", revision: 1, isDefault: false,
      assumed: { kind: "agent", locality: "local", tier: "agent" },
      role: "builder", roleSource: "metadata", groups: ["@local-agents"],
      tools: { list: ["demo__echo", "demo__fail"], call: ["demo__echo"] },
    });
    const byKey = Object.fromEntries(wide.body.decisions.map((d: { resource: string; action: string }) => [`${d.resource}:${d.action}`, d]));
    expect(byKey["demo__fail:call"]).toMatchObject({
      decision: "deny",
      decidedBy: { tier: "role", subject: "role:builder", entryIndex: 2, effect: "deny", label: "deny by role builder (entry 2)" },
      considered: [
        { tier: "role", entryIndex: 2, effect: "deny", resource: "demo__fail" },
        { tier: "group", entryIndex: 0, effect: "allow", resource: "*", label: "allow by group @local-agents (entry 0)" },
      ],
    });
    expect(byKey["demo__echo:call"]).toMatchObject({ decision: "allow", decidedBy: { tier: "group", entryIndex: 0 } });
    expect(byKey["demo:provide"]).toMatchObject({ decision: "allow", decidedBy: { tier: "agent", entryIndex: 3 } });

    const single = await f.rest("GET", "/mcp/acl/effective?subject=agent:a_alice&resource=demo__fail&action=call&role=", op);
    expect(single.body).toMatchObject({
      role: null, roleSource: null, decision: "allow",
      decidedBy: { tier: "group", subject: "group:@local-agents", entryIndex: 0, effect: "allow" },
      considered: [{ tier: "group", entryIndex: 0 }],
    });
    const nobody = await f.rest("GET", "/mcp/acl/effective?subject=agent:a_bravo&locality=external&resource=demo__echo&action=list", op);
    expect(nobody.body).toMatchObject({ assumed: { kind: "agent", tier: "agent" }, decision: "deny", decidedBy: null, considered: [] });
    expect((await f.rest("GET", "/mcp/acl/effective?subject=agent:a_alice&resource=demo&action=call", op)).status).toBe(400);
    expect((await f.rest("GET", "/mcp/acl/effective?subject=bravo", op)).status).toBe(400);

    f.hub.down = true;
    const noHub = await f.rest("GET", "/mcp/acl/effective?subject=principal:h_x", op);
    expect(noHub.body).toMatchObject({ hub: "unavailable", assumed: { kind: "human", locality: "local", tier: "agent" } });
    expect(noHub.body.tools).toBeUndefined();
  });

  it("preview lists who would gain or lose access for a proposed document or a role switch, storing nothing", async () => {
    const f = await fixture();
    const op = await f.token(OPERATOR);
    await f.register(op, "demo", ["echo"]);
    await f.db.execute(`INSERT INTO identities (agent_id, name, tier, metadata_json, updated_at)
      VALUES ('a_alice','alice','agent','{}',1), ('a_bravo','bravo','agent','{}',1)`);
    await f.setRole("a_bravo", "builder");
    await f.putAcl(op, withDefault({ subject: "role:builder", resource: "demo", actions: ["provide"] }));

    const proposed = {
      version: 1, groups: {},
      entries: [
        { subject: "group:@operators", resource: "*", actions: ["list", "call", "provide"] },
        { subject: "group:@local-agents", resource: "*", actions: ["list"] },
        { subject: "role:builder", resource: "demo", actions: ["provide"] },
      ],
    };
    const preview = await f.rest("POST", "/mcp/acl/preview", op, { acl: proposed });
    expect(preview.status).toBe(200);
    expect(preview.body).toEqual({
      basis: "hub", revision: 1, agents: 2, resources: 2, truncated: false,
      changes: [
        { subject: "agent:a_alice", resource: "demo__echo", action: "call", from: "allow", to: "deny" },
        { subject: "agent:a_bravo", resource: "demo__echo", action: "call", from: "allow", to: "deny" },
      ],
      counts: { losing: 2, gaining: 0 },
    });
    expect((await f.rest("GET", "/mcp/acl", op)).body.revision).toBe(1);

    const roles = await f.rest("POST", "/mcp/acl/preview", op, { roles: { a_alice: "builder", a_bob: null } });
    expect(roles.body.changes).toEqual([
      { subject: "agent:a_alice", resource: "demo", action: "provide", from: "deny", to: "allow" },
      { subject: "agent:a_bravo", resource: "demo", action: "provide", from: "allow", to: "deny" },
    ]);
    expect(roles.body.counts).toEqual({ losing: 1, gaining: 1 });

    f.hub.down = true;
    const offline = await f.rest("POST", "/mcp/acl/preview", op, { roles: { a_alice: "builder" } });
    expect(offline.body).toMatchObject({ basis: "acl", resources: 1, counts: { gaining: 1, losing: 0 } });

    expect((await f.rest("POST", "/mcp/acl/preview", op, {})).status).toBe(400);
    expect((await f.rest("POST", "/mcp/acl/preview", op, { acl: { ...proposed, entries: [{ subject: "*", resource: "*", actions: ["list"] }] } })).status).toBe(400);
  });

  it("preview reports truncated past the agent cap", async () => {
    const f = await fixture();
    const op = await f.token(OPERATOR);
    const values = Array.from({ length: 2001 }, (_, i) => `('a_${String(i).padStart(5, "0")}','n${i}','agent','{}',1)`).join(",");
    await f.db.execute(`INSERT INTO identities (agent_id, name, tier, metadata_json, updated_at) VALUES ${values}`);
    f.hub.down = true;
    const preview = await f.rest("POST", "/mcp/acl/preview", op, { roles: { a_00001: "builder" } });
    expect(preview.body).toMatchObject({ truncated: true, agents: 2000 });
  });
});

describe("local operators only: ACL management and metadata.role", () => {
  it("refuses a remote Admin with admin:* on every ACL route, at the edge and in the handler", async () => {
    const f = await fixture();
    const remote = await f.token(REMOTE_ADMIN);
    const op = await f.token(OPERATOR);
    for (const [method, path, body] of ACL_ROUTES) {
      const res = await f.rest(method, path, remote, body);
      expect({ method, path, status: res.status, code: res.body?.error?.code })
        .toEqual({ method, path, status: 403, code: "forbidden" });
    }
    // The handler check is authoritative on its own (no route policy in front of it).
    const deps = { db: async () => f.db, mcpAcl: createMemoryMcpAclStore({ now: () => NOW }) } as unknown as ApiDeps;
    for (const [method, rawPath, body] of ACL_ROUTES) {
      const [path, qs] = rawPath.split("?");
      const res = await handle({
        method, path: `/api/v1${path}`, query: Object.fromEntries(new URLSearchParams(qs ?? "")),
        headers: {}, caller: REMOTE_ADMIN, body,
      }, deps);
      expect({ method, path, status: res.status, message: (res.body as { error?: { message?: string } }).error?.message })
        .toEqual({ method, path, status: 403, message: "requires a local operator" });
      const local = await handle({
        method, path: `/api/v1${path}`, query: Object.fromEntries(new URLSearchParams(qs ?? "")),
        headers: {}, caller: OPERATOR, body,
      }, deps);
      expect({ method, path, status: local.status }).toEqual({ method, path, status: 200 });
    }
    // A local operator still manages the ACL through real dispatch.
    expect((await f.rest("GET", "/mcp/acl", op)).status).toBe(200);
    expect((await f.rest("GET", "/mcp/acl/audit", op)).status).toBe(200);
  });

  it("admits a privileged agent (local Admin-tier agent with admin:*) on every ACL route, at the edge and in the handler", async () => {
    const f = await fixture();
    const agent = await f.token(LOCAL_ADMIN_AGENT);
    for (const [method, path, body] of ACL_ROUTES) {
      const res = await f.rest(method, path, agent, body);
      expect([401, 403], `${method} ${path}: ${JSON.stringify(res.body)}`).not.toContain(res.status);
    }
  });

  it("still refuses a privileged agent's shape without its own credential in the handler", async () => {
    const f = await fixture();
    const deps = { db: async () => f.db, mcpAcl: createMemoryMcpAclStore({ now: () => NOW }) } as unknown as ApiDeps;
    for (const [method, rawPath, body] of ACL_ROUTES) {
      const [path, qs] = rawPath.split("?");
      const res = await handle({
        method, path: `/api/v1${path}`, query: Object.fromEntries(new URLSearchParams(qs ?? "")),
        headers: {}, caller: { ...LOCAL_ADMIN_AGENT, tokenId: undefined, clientKey: undefined }, body,
      }, deps);
      expect({ method, path, status: res.status, message: (res.body as { error?: { message?: string } }).error?.message })
        .toEqual({ method, path, status: 403, message: "requires a local human operator or a privileged agent" });
    }
    // The ACL stayed at the seeded default: nothing was written by the refused PUT.
    const op = await f.token(OPERATOR);
    expect((await f.rest("GET", "/mcp/acl", op)).body).toMatchObject({ revision: 0, isDefault: true });
  });

  it("metadata.role is operator-only: early 403, operator passthrough, daemon refusal as 403, role changes audited", async () => {
    const daemon: Record<string, { metadata: Record<string, unknown>; revision: number }> = {
      a_alice: { metadata: { role: "reviewer", nexusAclAudit: { events: [] } }, revision: 1 },
      a_bob: { metadata: {}, revision: 1 },
    };
    const submitted: Array<Record<string, unknown>> = [];
    let refuseNext = false;
    const commands: CommandIntentSender = {
      submit: async (_kind, raw) => {
        const req = raw as { id: string; metadata: Record<string, unknown>; replace?: boolean };
        submitted.push(req as Record<string, unknown>);
        if (refuseNext) {
          refuseNext = false;
          throw new GatewayError(-32015, "agent metadata key `role` is operator-only", { code: "forbidden" });
        }
        const state = daemon[req.id] ?? (daemon[req.id] = { metadata: {}, revision: 0 });
        const before = state.metadata.role ?? null;
        const next = req.replace ? { ...req.metadata } : { ...state.metadata, ...req.metadata };
        for (const [key, value] of Object.entries(next)) if (value === null) delete next[key];
        state.revision += 1;
        if ((next.role ?? null) !== before) {
          next.nexusAclAudit = {
            last: { kind: "role", from: before, to: next.role ?? null, actorId: "session:local-operator", revision: state.revision },
            events: [],
          };
        }
        state.metadata = next;
        return { entity: "agent", id: req.id, agentId: req.id, metadata: next, revision: state.revision, etag: `"${state.revision}"` } as never;
      },
    };
    const f = await fixture({ commands });
    await f.db.batch([
      `INSERT INTO identities (agent_id, name, owner, role, tier, metadata_json, updated_at) VALUES
        ('a_alice', 'alice', NULL, 'agent', 'agent', '{}', 1), ('a_bravo', 'bravo', NULL, 'agent', 'agent', '{}', 1)`,
      `INSERT INTO agent_metadata (agent_id, metadata_json, revision, updated_at) VALUES
        ('a_alice', '{"role":"reviewer","nexusAclAudit":{"events":[]}}', 1, 1), ('a_bravo', '{}', 1, 1)`,
    ], "write");
    const alice = await f.token(ALICE);
    const remote = await f.token(REMOTE_ADMIN);
    const op = await f.token(OPERATOR);
    const patch = (bearer: string, id: string, body: unknown) => f.rest("PATCH", `/agents/${id}/metadata`, bearer, body);

    // Early refusals: nothing reaches command ingress.
    for (const [bearer, id, body] of [
      [alice, "a_alice", { metadata: { role: "lead" } }],
      [alice, "a_bravo", { metadata: { role: "lead" } }],
      [alice, "a_alice", { metadata: { role: null } }],
      [alice, "a_alice", { metadata: { custom: 1, nexusAclAudit: { events: [] } }, replace: true }],
      [alice, "a_alice", { metadata: { nexusAclAudit: null } }],
      [remote, "a_bravo", { metadata: { role: "lead" } }],
      [op, "a_alice", { metadata: { nexusAclAudit: { events: [], forged: true } } }],
      [op, "a_alice", { metadata: { role: "reviewer" }, replace: true }],
    ] as Array<[string, string, unknown]>) {
      const res = await patch(bearer, id, body);
      expect({ id, body, status: res.status, code: res.body?.error?.code }).toEqual({ id, body, status: 403, code: "forbidden" });
    }
    expect(submitted).toEqual([]);

    // Ordinary keys, a no-op role merge and a role/audit-preserving replace pass through.
    expect((await patch(alice, "a_alice", { metadata: { lens: { jobRole: "worker" } } })).status).toBe(200);
    expect((await patch(alice, "a_alice", { metadata: { role: "reviewer" } })).status).toBe(200);
    expect((await patch(alice, "a_alice", {
      metadata: { role: "reviewer", nexusAclAudit: { events: [] }, custom: 1 }, replace: true,
    })).status).toBe(200);
    expect(submitted).toHaveLength(3);

    // The daemon stays authoritative: an unknown agent's replace is forwarded, and its refusal is 403.
    refuseNext = true;
    const refused = await patch(alice, "a_carol", { metadata: { custom: 1 }, replace: true });
    expect(refused.status).toBe(403);
    expect(refused.body.error).toMatchObject({ code: "forbidden", message: "agent metadata key `role` is operator-only" });

    // The local operator sets a role; the Gateway audit shows it with the daemon's actor.
    const set = await patch(op, "a_bravo", { metadata: { role: "lead" } });
    expect(set.status).toBe(200);
    expect(set.body.metadata.role).toBe("lead");
    const audit = await f.rest("GET", "/mcp/acl/audit", op);
    expect(audit.body.entries).toEqual([{
      revision: 0, actor: "session:local-operator", at: NOW,
      changes: [{ op: "role", agentId: "a_bravo", role: { from: null, to: "lead" }, metadataRevision: 2 }],
    }]);
  });
});
