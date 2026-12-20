import { createClient, type Client } from "@libsql/client";
import { describe, expect, it } from "vitest";

import { mcpAclDocumentSchema, mcpAclPreviewSchema } from "@server/api/schemas";
import { migrateGatewayStore } from "@server/store/migrations";
import { applyDomain2DurableTestSchema } from "../../test/domain2DurableTestDb";
import { Kind, Locality, Tier } from "@shared/types";
import {
  createDbMcpAclStore,
  createDbMcpRoleResolver,
  createMemoryMcpAclStore,
  DEFAULT_MCP_ACL,
  diffMcpAcl,
  evaluateMcpAcl,
  loadMcpAccess,
  mcpAclAllows,
  mcpAclMatchedGroups,
  mcpAclResourceCovers,
  MCP_ACCESS_DENIALS_RETENTION,
  type McpAclDocument,
  type McpAclSubjectFacts,
} from "./acl";

const LOCAL_AGENT: McpAclSubjectFacts = { agentId: "a_alice", kind: Kind.Agent, locality: Locality.Local, tier: Tier.Agent };
const OPERATOR: McpAclSubjectFacts = { principalId: "h_op", kind: Kind.Human, locality: Locality.Local, tier: Tier.Admin };
const REMOTE_ADMIN: McpAclSubjectFacts = { agentId: "a_far", principalId: "p_far", kind: Kind.Agent, locality: Locality.External, tier: Tier.Admin };

const tool = (name: string) => ({ type: "tool" as const, name });
const provider = (id: string) => ({ type: "provider" as const, provider: id });

function doc(entries: McpAclDocument["entries"], groups: McpAclDocument["groups"] = {}): McpAclDocument {
  return { version: 1, groups, entries };
}

describe("MCP ACL evaluator", () => {
  it("default document: local agents list+call, operators also provide, default deny otherwise", () => {
    expect(mcpAclAllows(DEFAULT_MCP_ACL, LOCAL_AGENT, "list", tool("demo__echo"))).toBe(true);
    expect(mcpAclAllows(DEFAULT_MCP_ACL, LOCAL_AGENT, "call", tool("demo__echo"))).toBe(true);
    expect(mcpAclAllows(DEFAULT_MCP_ACL, LOCAL_AGENT, "provide", provider("demo"))).toBe(false);
    expect(mcpAclAllows(DEFAULT_MCP_ACL, OPERATOR, "provide", provider("demo"))).toBe(true);
    const humanNonAdmin = { ...OPERATOR, tier: Tier.Agent };
    expect(mcpAclAllows(DEFAULT_MCP_ACL, humanNonAdmin, "list", tool("demo__echo"))).toBe(false);
    expect(evaluateMcpAcl(DEFAULT_MCP_ACL, humanNonAdmin, "list", tool("demo__echo")))
      .toEqual({ decision: "deny", decidedBy: null, considered: [] });
  });

  it("built-in groups never cover remote Principals; explicit agent:/principal: entries and user groups do", () => {
    for (const action of ["list", "call"] as const) {
      expect(mcpAclAllows(DEFAULT_MCP_ACL, REMOTE_ADMIN, action, tool("demo__echo"))).toBe(false);
    }
    expect(mcpAclAllows(DEFAULT_MCP_ACL, REMOTE_ADMIN, "provide", provider("demo"))).toBe(false);
    expect(mcpAclMatchedGroups(DEFAULT_MCP_ACL, REMOTE_ADMIN)).toEqual([]);

    const byAgent = doc([{ subject: "agent:a_far", resource: "demo__echo", actions: ["call"] }]);
    expect(mcpAclAllows(byAgent, REMOTE_ADMIN, "call", tool("demo__echo"))).toBe(true);
    expect(mcpAclAllows(byAgent, REMOTE_ADMIN, "call", tool("demo__fail"))).toBe(false);
    const byPrincipal = doc([{ subject: "principal:p_far", resource: "demo", actions: ["list"] }]);
    expect(mcpAclAllows(byPrincipal, REMOTE_ADMIN, "list", tool("demo__fail"))).toBe(true);
    const byGroup = doc([{ subject: "group:partners", resource: "*", actions: ["list"] }], { partners: ["principal:p_far"] });
    expect(mcpAclAllows(byGroup, REMOTE_ADMIN, "list", tool("x__y"))).toBe(true);
    expect(mcpAclMatchedGroups(byGroup, REMOTE_ADMIN)).toEqual(["partners"]);
    expect(mcpAclMatchedGroups(byGroup, LOCAL_AGENT)).toEqual(["@local-agents"]);
    expect(mcpAclMatchedGroups(byGroup, OPERATOR)).toEqual(["@operators"]);
  });

  it("resource wildcards: *, provider covers its tools and itself, prefix*, provider__*, exact tool", () => {
    expect(mcpAclResourceCovers("*", tool("node__demo__echo"))).toBe(true);
    expect(mcpAclResourceCovers("demo", provider("demo"))).toBe(true);
    expect(mcpAclResourceCovers("demo", tool("demo__echo"))).toBe(true);
    expect(mcpAclResourceCovers("demo", tool("demox__echo"))).toBe(false);
    expect(mcpAclResourceCovers("demo", tool("node__demo__echo"))).toBe(false);
    expect(mcpAclResourceCovers("de*", provider("demo"))).toBe(true);
    expect(mcpAclResourceCovers("de*", tool("dev__x"))).toBe(true);
    expect(mcpAclResourceCovers("de*", provider("other"))).toBe(false);
    expect(mcpAclResourceCovers("demo__*", tool("demo__echo"))).toBe(true);
    expect(mcpAclResourceCovers("demo__*", provider("demo"))).toBe(false);
    expect(mcpAclResourceCovers("demo__echo", tool("demo__echo"))).toBe(true);
    expect(mcpAclResourceCovers("demo__echo", tool("demo__fail"))).toBe(false);
  });

  it("precedence: explicit beats role beats group; deny beats allow inside a tier; considered is ordered and labelled", () => {
    const facts = { ...LOCAL_AGENT, role: "builder" };
    const acl = doc([
      { subject: "group:@local-agents", resource: "*", actions: ["call"] },
      { subject: "role:builder", resource: "demo", actions: ["call"], effect: "deny" },
      { subject: "agent:a_alice", resource: "demo__echo", actions: ["call"] },
      { subject: "role:builder", resource: "demo__fail", actions: ["call"] },
    ]);
    // Per-agent allow beats the role deny.
    const echo = evaluateMcpAcl(acl, facts, "call", tool("demo__echo"));
    expect(echo.decision).toBe("allow");
    expect(echo.decidedBy).toEqual({ tier: "agent", subject: "agent:a_alice", entryIndex: 2, effect: "allow", label: "allow by agent a_alice (entry 2)" });
    expect(echo.considered.map((c) => [c.tier, c.entryIndex])).toEqual([["agent", 2], ["role", 1], ["group", 0]]);
    expect(echo.considered[1]!.label).toBe("deny by role builder (entry 1)");
    // Within the role tier the deny (entry 1) beats the allow (entry 3).
    const fail = evaluateMcpAcl(acl, facts, "call", tool("demo__fail"));
    expect(fail.decision).toBe("deny");
    expect(fail.decidedBy).toMatchObject({ tier: "role", entryIndex: 1 });
    // Role entries outrank the group allow; other providers fall back to the group.
    expect(mcpAclAllows(acl, facts, "call", tool("other__x"))).toBe(true);
    // Without the role, the group decides.
    expect(mcpAclAllows(acl, LOCAL_AGENT, "call", tool("demo__fail"))).toBe(true);

    // Per-agent deny beats a role allow.
    const agentDeny = doc([
      { subject: "role:builder", resource: "*", actions: ["call"] },
      { subject: "agent:a_alice", resource: "demo__echo", actions: ["call"], effect: "deny" },
    ]);
    expect(mcpAclAllows(agentDeny, facts, "call", tool("demo__echo"))).toBe(false);
    expect(mcpAclAllows(agentDeny, facts, "call", tool("demo__fail"))).toBe(true);

    // Role allow beats default deny for provide.
    const roleProvide = doc([...DEFAULT_MCP_ACL.entries, { subject: "role:builder", resource: "demo", actions: ["provide"] }]);
    expect(mcpAclAllows(roleProvide, facts, "provide", provider("demo"))).toBe(true);
    expect(mcpAclAllows(roleProvide, LOCAL_AGENT, "provide", provider("demo"))).toBe(false);

    // Deny beats allow inside the group tier too.
    const groupDeny = doc([
      { subject: "group:@local-agents", resource: "*", actions: ["list"] },
      { subject: "group:@local-agents", resource: "demo", actions: ["list"], effect: "deny" },
    ]);
    expect(mcpAclAllows(groupDeny, LOCAL_AGENT, "list", tool("demo__echo"))).toBe(false);
  });

  it("labels seeded-default group entries as the default tier", () => {
    const decision = evaluateMcpAcl(DEFAULT_MCP_ACL, LOCAL_AGENT, "call", tool("demo__echo"), { isDefault: true });
    expect(decision.decidedBy).toMatchObject({ tier: "default", label: "allow by default group @local-agents (entry 0)" });
  });

  it("role entries never apply to remote or non-agent Principals", () => {
    const acl = doc([{ subject: "role:builder", resource: "*", actions: ["list", "call", "provide"] }]);
    expect(mcpAclAllows(acl, { ...REMOTE_ADMIN, role: "builder" }, "call", tool("demo__echo"))).toBe(false);
    expect(mcpAclAllows(acl, { ...OPERATOR, role: "builder" }, "call", tool("demo__echo"))).toBe(false);
    expect(mcpAclAllows(acl, { ...LOCAL_AGENT, role: "builder" }, "call", tool("demo__echo"))).toBe(true);
  });

  it("loadMcpAccess resolves the role per request and only for local agents", async () => {
    const store = createMemoryMcpAclStore({ initial: doc([{ subject: "role:builder", resource: "*", actions: ["call"] }]) });
    let role: string | undefined = "builder";
    let lookups = 0;
    const seams = { mcpAcl: store, mcpRoles: async () => { lookups++; return role; } };
    const caller = { name: "alice", project: "default", kind: Kind.Agent, agentId: "a_alice" };
    expect((await loadMcpAccess(seams, caller)).allows("call", tool("demo__echo"))).toBe(true);
    role = "reviewer";
    expect((await loadMcpAccess(seams, caller)).allows("call", tool("demo__echo"))).toBe(false);
    const remote = { ...caller, locality: Locality.External };
    role = "builder";
    expect((await loadMcpAccess(seams, remote)).allows("call", tool("demo__echo"))).toBe(false);
    expect(lookups).toBe(2);
  });
});

describe("MCP ACL document validation", () => {
  const issues = (value: unknown) => {
    const r = mcpAclDocumentSchema.safeParse(value);
    return r.success ? [] : r.error.issues.map((i) => `${i.path.join(".")}: ${i.message}`);
  };

  it("accepts the default and a full document", () => {
    expect(issues(DEFAULT_MCP_ACL)).toEqual([]);
    expect(issues(doc([
      { subject: "group:team", resource: "demo__*", actions: ["list", "call"], note: "team tools" },
      { subject: "role:builder.v2", resource: "de*", actions: ["provide"], effect: "deny" },
      { subject: "principal:h_abc", resource: "demo__echo", actions: ["call"] },
    ], { team: ["agent:a_alice", "principal:h_abc"] }))).toEqual([]);
  });

  it("rejects bad grammar with path-level messages", () => {
    expect(issues(doc([{ subject: "*", resource: "*", actions: ["list"] }]))[0]).toMatch(/^entries\.0\.subject: a bare \*/);
    expect(issues(doc([{ subject: "agent:alice", resource: "*", actions: ["list"] }]))[0]).toMatch(/^entries\.0\.subject:/);
    expect(issues(doc([{ subject: "group:nope", resource: "*", actions: ["list"] }]))[0]).toMatch(/group 'nope' is not defined/);
    expect(issues(doc([{ subject: "group:@everyone", resource: "*", actions: ["list"] }]))[0]).toMatch(/unknown built-in/);
    expect(issues(doc([{ subject: "role:-x", resource: "*", actions: ["list"] }]))[0]).toMatch(/^entries\.0\.subject: role id/);
    for (const resource of ["Demo", "demo__", "demo__a__b", "*demo", "demo__ech o", `demo__${"x".repeat(60)}`]) {
      expect(issues(doc([{ subject: "group:@operators", resource, actions: ["list"] }]))[0]).toMatch(/^entries\.0\.resource:/);
    }
    expect(issues(doc([{ subject: "group:@operators", resource: "demo__echo", actions: ["provide"] }]))[0])
      .toMatch(/^entries\.0\.actions: provide applies to providers/);
    expect(issues(doc([{ subject: "group:@operators", resource: "*", actions: ["list", "list"] }]))[0]).toMatch(/duplicate action/);
    expect(issues(doc([{ subject: "group:@operators", resource: "*", actions: ["read" as never] }])).length).toBeGreaterThan(0);
  });

  it("rejects unknown fields, built-in redefinition and bad members", () => {
    expect(issues({ ...DEFAULT_MCP_ACL, extra: 1 }).length).toBeGreaterThan(0);
    expect(issues(doc([{ subject: "group:@operators", resource: "*", actions: ["list"], why: "x" } as never])).length).toBeGreaterThan(0);
    expect(issues(doc([], { "@local-agents": ["agent:a_x"] }))[0]).toMatch(/^groups\.@local-agents: built-in/);
    expect(issues(doc([], { team: ["group:other"] }))[0]).toMatch(/^groups\.team\.0:/);
    expect(issues(doc([], { team: ["*"] }))[0]).toMatch(/^groups\.team\.0:/);
    expect(issues(doc([], { Team: [] }))[0]).toMatch(/^groups\.Team:/);
  });

  it("bounds sizes", () => {
    const entry = { subject: "group:@operators", resource: "*", actions: ["list" as const] };
    expect(issues(doc(Array.from({ length: 1000 }, () => entry)))).toEqual([]);
    expect(issues(doc(Array.from({ length: 1001 }, () => entry))).length).toBeGreaterThan(0);
    const groups = Object.fromEntries(Array.from({ length: 101 }, (_, i) => [`g${i}`, []]));
    expect(issues(doc([], groups))[0]).toMatch(/^groups: at most 100/);
    const members = Array.from({ length: 501 }, (_, i) => `agent:a_${i}`);
    expect(issues(doc([], { big: members })).length).toBeGreaterThan(0);
    expect(issues(doc([{ ...entry, note: "x".repeat(501) }])).length).toBeGreaterThan(0);
  });

  it("preview body needs acl, roles or both; roles use the subject grammar", () => {
    expect(mcpAclPreviewSchema.safeParse({}).success).toBe(false);
    expect(mcpAclPreviewSchema.safeParse({ roles: { a_alice: "builder", a_bob: null } }).success).toBe(true);
    expect(mcpAclPreviewSchema.safeParse({ roles: { alice: "builder" } }).success).toBe(false);
    expect(mcpAclPreviewSchema.safeParse({ roles: { a_alice: "-bad" } }).success).toBe(false);
    expect(mcpAclPreviewSchema.safeParse({ acl: DEFAULT_MCP_ACL }).success).toBe(true);
  });
});

describe("MCP ACL audit diff", () => {
  it("reports adds, removes, action/effect changes and group changes", () => {
    const before = doc([
      { subject: "group:@local-agents", resource: "*", actions: ["list", "call"] },
      { subject: "agent:a_alice", resource: "demo", actions: ["call"] },
    ], { team: ["agent:a_alice"] });
    const after = doc([
      { subject: "group:@local-agents", resource: "*", actions: ["call", "list"] },
      { subject: "agent:a_alice", resource: "demo", actions: ["call"], effect: "deny" },
      { subject: "role:builder", resource: "demo", actions: ["provide"] },
    ], { team: ["agent:a_alice", "agent:a_bravo"], ops: [] });
    expect(diffMcpAcl(before, after)).toEqual([
      { op: "change", entryIndex: 1, subject: "agent:a_alice", resource: "demo", effect: { from: "allow", to: "deny" } },
      { op: "add", entryIndex: 2, subject: "role:builder", resource: "demo", actions: { from: null, to: ["provide"] }, effect: { from: null, to: "allow" } },
      { op: "add", group: "ops", members: { from: null, to: [] } },
      { op: "change", group: "team", members: { from: ["agent:a_alice"], to: ["agent:a_alice", "agent:a_bravo"] } },
    ]);
    expect(diffMcpAcl(after, before).filter((c) => c.op === "remove")).toHaveLength(2);
  });
});

async function migratedDb(): Promise<Client> {
  const db = createClient({ url: ":memory:" });
  await migrateGatewayStore(db);
  await applyDomain2DurableTestSchema(db);
  return db;
}

describe("Gateway-DB MCP ACL store (real migrations)", () => {
  const OTHER = doc([{ subject: "group:@operators", resource: "*", actions: ["list"] }]);

  it("serves the default at revision 0, bumps on PUT, refuses stale revisions and persists", async () => {
    const db = await migratedDb();
    try {
      let t = 100;
      const store = createDbMcpAclStore(() => db, { now: () => t++ });
      expect(await store.get()).toEqual({ revision: 0, acl: DEFAULT_MCP_ACL, isDefault: true });
      expect(await store.put(OTHER, 1, "h_op")).toEqual({ ok: false, currentRevision: 0 });
      const first = await store.put(OTHER, 0, "h_op");
      expect(first).toMatchObject({ ok: true, state: { revision: 1, isDefault: false, updatedBy: "h_op" } });
      expect(await store.put(DEFAULT_MCP_ACL, 0, "h_op")).toEqual({ ok: false, currentRevision: 1 });
      expect((await store.put(DEFAULT_MCP_ACL, 1, "human:local:default:op")).ok).toBe(true);

      const reopened = createDbMcpAclStore(() => db);
      expect(await reopened.get()).toMatchObject({ revision: 2, acl: DEFAULT_MCP_ACL, isDefault: false, updatedBy: "human:local:default:op" });
      const audit = await reopened.audit(10);
      expect(audit.map((a) => [a.revision, a.actor])).toEqual([[2, "human:local:default:op"], [1, "h_op"]]);
      expect(audit[1]!.changes.length).toBeGreaterThan(0);
      expect(audit[0]!.acl).toEqual(DEFAULT_MCP_ACL);
      expect(await reopened.audit(1)).toHaveLength(1);
    } finally {
      db.close();
    }
  });

  it("writes no audit row on a refused PUT and neither row when the audit write fails", async () => {
    const db = await migratedDb();
    try {
      const store = createDbMcpAclStore(() => db);
      await store.put(OTHER, 5, "h_op");
      expect((await db.execute("SELECT COUNT(*) AS n FROM gateway_mcp_acl_audit")).rows[0]!.n).toBe(0);
      await db.execute("CREATE TRIGGER fail_audit BEFORE INSERT ON gateway_mcp_acl_audit BEGIN SELECT RAISE(ABORT, 'audit down'); END");
      await expect(store.put(OTHER, 0, "h_op")).rejects.toThrow();
      expect((await db.execute("SELECT COUNT(*) AS n FROM gateway_mcp_acl")).rows[0]!.n).toBe(0);
      expect(await store.get()).toMatchObject({ revision: 0, isDefault: true });
      await db.execute("DROP TRIGGER fail_audit");
      await store.put(OTHER, 0, "h_op");
      await db.execute("CREATE TRIGGER fail_audit BEFORE INSERT ON gateway_mcp_acl_audit BEGIN SELECT RAISE(ABORT, 'audit down'); END");
      await expect(store.put(DEFAULT_MCP_ACL, 1, "h_op")).rejects.toThrow();
      expect(await store.get()).toMatchObject({ revision: 1, acl: OTHER });
      expect((await db.execute("SELECT COUNT(*) AS n FROM gateway_mcp_acl_audit")).rows[0]!.n).toBe(1);
    } finally {
      db.close();
    }
  });

  it("fails closed on a stored document that no longer validates", async () => {
    const db = await migratedDb();
    try {
      await db.execute("INSERT INTO gateway_mcp_acl VALUES (1, 3, '{\"version\":1,\"entries\":[{\"subject\":\"*\",\"resource\":\"*\",\"actions\":[\"call\"]}]}', 1, 'x')");
      const store = createDbMcpAclStore(() => db);
      await expect(store.get()).rejects.toThrow("invalid");
      await expect(loadMcpAccess({ mcpAcl: store }, { name: "a", project: "p" })).rejects.toThrow();
    } finally {
      db.close();
    }
  });

  it("keeps the newest denials, filters by subject, and lists known agents with metadata roles", async () => {
    const db = await migratedDb();
    try {
      const store = createDbMcpAclStore(() => db, { now: () => 7 });
      await store.recordDenial({ subject: "agent:a_alice", resource: "demo__x", action: "call", reason: "acl", decidedBy: null });
      await store.recordDenial({ subject: "agent:a_bravo", resource: "demo", action: "provide", reason: "scope", decidedBy: null });
      expect(await store.denials({ limit: 10 })).toEqual([
        { at: 7, subject: "agent:a_bravo", resource: "demo", action: "provide", reason: "scope", decidedBy: null },
        { at: 7, subject: "agent:a_alice", resource: "demo__x", action: "call", reason: "acl", decidedBy: null },
      ]);
      expect(await store.denials({ limit: 10, subject: "agent:a_alice" })).toHaveLength(1);
      // Retention: rows older than the newest MCP_ACCESS_DENIALS_RETENTION are pruned on insert.
      await db.execute({
        sql: `UPDATE gateway_id_sequences SET next_id = next_id + ? WHERE name = 'gateway_mcp_access_denials'`,
        args: [MCP_ACCESS_DENIALS_RETENTION],
      });
      await store.recordDenial({ subject: "agent:a_carol", resource: "demo", action: "provide", reason: "owner", decidedBy: null });
      expect((await store.denials({ limit: 10 })).map((d) => d.subject)).toEqual(["agent:a_carol"]);

      await db.execute("INSERT INTO identities_directory_v1 (agent_id, name, tier, status, active_session_id, updated_at) VALUES ('a_alice','alice','agent','online',NULL,1), ('a_ops','ops','admin','online',NULL,1), ('a_bravo','bravo','agent','online',NULL,1)");
      await db.execute(`INSERT INTO identities_metadata_v1 (agent_id, metadata_json, revision, updated_at) VALUES
        ('a_alice', '{"role":"builder"}', 1, 1), ('a_bravo', '{"role":{"id":"builder"}}', 1, 1)`);
      expect(await store.knownAgents(10)).toEqual([
        { agentId: "a_alice", name: "alice", tier: Tier.Agent, role: "builder" },
        { agentId: "a_bravo", name: "bravo", tier: Tier.Agent },
        { agentId: "a_ops", name: "ops", tier: Tier.Admin },
      ]);
    } finally {
      db.close();
    }
  });

  it("role resolver reads metadata.role (plain string only) for local agents", async () => {
    const db = await migratedDb();
    try {
      const resolve = createDbMcpRoleResolver(() => db);
      const caller = { name: "alice", project: "default", agentId: "a_alice", kind: Kind.Agent };
      expect(await resolve(caller)).toBeUndefined();
      await db.execute(`INSERT INTO identities_metadata_v1 (agent_id, metadata_json, revision, updated_at) VALUES ('a_alice', '{"role":"builder"}', 1, 1)`);
      expect(await resolve(caller)).toBe("builder");
      expect(await resolve({ ...caller, locality: Locality.External })).toBeUndefined();
      expect(await resolve({ ...caller, kind: Kind.Human })).toBeUndefined();
      for (const bad of ['{"role":{"id":"builder"}}', '{"role":null}', '{"role":"-bad"}', '{"role":7}']) {
        await db.execute({ sql: "UPDATE identities_metadata_v1 SET metadata_json = ? WHERE agent_id = 'a_alice'", args: [bad] });
        expect(await resolve(caller)).toBeUndefined();
      }
    } finally {
      db.close();
    }
  });
});
