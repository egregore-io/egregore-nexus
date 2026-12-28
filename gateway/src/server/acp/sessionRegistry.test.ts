// @vitest-environment node
import { afterEach, expect, it } from "vitest";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { Client, InStatement } from "@libsql/client";
import { createGatewayStore } from "../store/client";
import { applyGatewayDurableTestSchema, seedTestIdentity, seedTestRuntime } from "../store/tests/durableTestSchema";
import { initializeAcpContextStore } from "./contextStore";
import { makeAcpSessionRegistry, type AcpContextBinding, type AcpNativeContextDescriptor } from "./sessionRegistry";
import { makeAcpContextOwnerResolver, type AcpContextOwner } from "./contextOwner";
import { issueBearerToken } from "../identity/bearer";
import { Kind, Tier } from "@shared/types";

const clients: Client[] = []; const directories: string[] = [];
afterEach(() => { for (const db of clients.splice(0)) db.close(); for (const d of directories.splice(0)) rmSync(d, { recursive: true, force: true }); });
const binding: AcpContextBinding = { agentId: "agent", backendId: "adapter", runtimeId: "runtime", sessionId: "session", nativeOwnerGeneration: "generation" };
// Synthetic repository fixtures are NOT native adapter attestation.
const descriptor: AcpNativeContextDescriptor = { ...binding, nativeContextId: "private-native-context", provenance: "captured-success:test" };
const owner: AcpContextOwner = { namespace: "human", id: `h_${"1".repeat(24)}`, project: "default" };
async function fixture() {
  const dir = mkdtempSync(join(tmpdir(), "nexus-acp-registry-")); directories.push(dir);
  const config = { url: `file:${join(dir, "gateway.db")}` };
  const db = await createGatewayStore(config); clients.push(db); const storeInstanceId = await initializeAcpContextStore(db);
  let currentOwner = owner; let currentBinding = binding; let granted = true; let checks = 0;
  const authorize = async (_target: AcpContextBinding, _operation: "register" | "resolve") => {
    checks++; if (!granted) throw new Error("private denied credential");
    return { owner: currentOwner, binding: currentBinding };
  };
  const deps = { db, storeInstanceId, authorize };
  return { db, config, deps, registry: makeAcpSessionRegistry(deps), setOwner: (v: AcpContextOwner) => { currentOwner = v; }, setBinding: (v: AcpContextBinding) => { currentBinding = v; }, grant: (v: boolean) => { granted = v; }, checks: () => checks };
}
async function rows(db: Client) { return (await db.execute("SELECT * FROM gateway_acp_context_aliases ORDER BY alias")).rows; }

it("atomically converges concurrent identical registrations and resolves immutable metadata after reopen", async () => {
  const f = await fixture();
  const aliases = await Promise.all(Array.from({ length: 12 }, () => f.registry.register(descriptor)));
  expect(new Set(aliases).size).toBe(1); expect(aliases[0]).toMatch(/^acp_[a-f0-9-]{36}$/); expect(await rows(f.db)).toHaveLength(1);
  const record = await f.registry.resolve(aliases[0]!, binding);
  expect(record).toEqual({ alias: aliases[0], owner, descriptor, createdAt: expect.any(Number) });
  expect(Object.isFrozen(record)).toBe(true); expect(Object.isFrozen(record.descriptor)).toBe(true); expect(Object.isFrozen(record.owner)).toBe(true);
  f.db.close(); const db = await createGatewayStore(f.config); clients.push(db);
  const registry = makeAcpSessionRegistry({ ...f.deps, db, storeInstanceId: await initializeAcpContextStore(db) });
  expect(await registry.register(descriptor)).toBe(aliases[0]); expect(await registry.resolve(aliases[0]!, binding)).toEqual(record);
});

it.each(["agentId", "provenance"] as const)("rejects conflicting %s without replacing any row", async field => {
  const f = await fixture(); await f.registry.register(descriptor); const before = await rows(f.db);
  const conflict = { ...descriptor, [field]: "conflict" }; if (field === "agentId") f.setBinding({ ...binding, agentId: "conflict" });
  await expect(f.registry.register(conflict)).rejects.toThrow("ACP context registry unavailable or denied");
  expect(await rows(f.db)).toEqual(before);
});

it("never discloses an existing alias/descriptor to another owner, facet or project through registration or guessed resolution", async () => {
  const f = await fixture(); const alias = await f.registry.register(descriptor); const before = await rows(f.db);
  for (const foreign of [
    { ...owner, id: `h_${"2".repeat(24)}` }, { ...owner, project: "other" },
    { namespace: "bearer-family" as const, id: "bf_different-family", project: "default" },
    { namespace: "local-store" as const, id: f.deps.storeInstanceId, project: "default" },
  ]) {
    f.setOwner(foreign);
    // Independently valid current authority permits only a new owner-scoped
    // identity; hidden foreign rows must not turn success into conflict.
    const ownAlias = await f.registry.register(descriptor);
    expect(ownAlias).not.toBe(alias);
    expect(await f.registry.register(descriptor)).toBe(ownAlias);
    expect((await f.registry.resolve(ownAlias, binding)).owner).toEqual(foreign);
    await expect(f.registry.resolve(alias, binding)).rejects.toThrow("ACP context registry unavailable or denied");
  }
  f.setOwner(owner);
  await expect(f.registry.resolve("acp_11111111-1111-4111-8111-111111111111", binding)).rejects.toThrow("ACP context registry unavailable or denied");
  expect((await rows(f.db)).find(row => row.alias === alias)).toEqual(before[0]);
  expect(await rows(f.db)).toHaveLength(5);
});

it("has the same foreign registration result shape with or without another owner's hidden retained row", async () => {
  const hidden = await fixture(); const absent = await fixture();
  const db = new Proxy(hidden.db, { get(target, key) {
    if (key === "transaction") return async () => {
      const tx = await target.transaction("write");
      return new Proxy(tx, { get(t, k) {
        if (k === "execute") return async (stmt: InStatement) => {
          const result = await t.execute(stmt);
          if (typeof stmt !== "string" && stmt.sql.includes("INSERT INTO gateway_acp_context_aliases")) hidden.grant(false);
          return result;
        };
        const value = Reflect.get(t, k); return typeof value === "function" ? value.bind(t) : value;
      } });
    };
    const value = Reflect.get(target, key); return typeof value === "function" ? value.bind(target) : value;
  } });
  await expect(makeAcpSessionRegistry({ ...hidden.deps, db }).register(descriptor)).rejects.toThrow();
  const retained = await rows(hidden.db); expect(retained).toHaveLength(1);
  const hiddenAlias = String(retained[0]?.alias);
  const foreign = { ...owner, id: `h_${"2".repeat(24)}` };
  hidden.setOwner(foreign); hidden.grant(true); absent.setOwner(foreign);
  const observed = async (f: Awaited<ReturnType<typeof fixture>>) => {
    try { return { outcome: "success", alias: await f.registry.register(descriptor) }; }
    catch (error) { return { outcome: "error", error: error instanceof Error ? { name: error.name, message: error.message } : error }; }
  };
  const withoutHidden = await observed(absent); const withHidden = await observed(hidden);
  expect(withoutHidden).toEqual({ outcome: "success", alias: expect.stringMatching(/^acp_/) });
  expect(withHidden).toEqual({ outcome: "success", alias: expect.stringMatching(/^acp_/) });
  if (withHidden.outcome === "success") expect(withHidden.alias).not.toBe(hiddenAlias);
  const refusal = async (f: Awaited<ReturnType<typeof fixture>>) => {
    try { return await f.registry.resolve(hiddenAlias, binding); }
    catch (error) { return error instanceof Error ? { name: error.name, message: error.message } : error; }
  };
  expect(await refusal(hidden)).toEqual(await refusal(absent));
  expect(await refusal(hidden)).toEqual({ name: "AcpContextRegistryError", message: "ACP context registry unavailable or denied" });
});

it.each(["agentId", "backendId", "runtimeId", "sessionId", "nativeOwnerGeneration"] as const)("never follows a successor %s binding for an old alias", async field => {
  const f = await fixture(); const alias = await f.registry.register(descriptor);
  const successor = { ...binding, [field]: "successor" }; f.setBinding(successor);
  await expect(f.registry.resolve(alias, binding)).rejects.toThrow();
  await expect(f.registry.resolve(alias, successor)).rejects.toThrow();
  if (field !== "agentId") {
    const newAlias = await f.registry.register({ ...descriptor, ...successor });
    expect(newAlias).not.toBe(alias);
    expect((await f.registry.resolve(newAlias, successor)).descriptor).toEqual({ ...descriptor, ...successor });
  }
});

it("requires a current authorization callback, not raw owner metadata", async () => {
  const f = await fixture(); f.grant(false);
  await expect(f.registry.register(descriptor)).rejects.toThrow();
  expect(await rows(f.db)).toHaveLength(0);
  expect(() => makeAcpSessionRegistry({ ...f.deps, authorize: undefined! })).toThrow("ACP context registry unavailable or denied");
});

it("rechecks authority after an awaited alias lookup and does not disclose removed grants or changed owners", async () => {
  const f = await fixture(); const alias = await f.registry.register(descriptor);
  for (const change of [() => f.grant(false), () => f.setOwner({ ...owner, project: "other" })]) {
    f.grant(true); f.setOwner(owner);
    const db = new Proxy(f.db, { get(target, key) {
      if (key === "execute") return async (...args: unknown[]) => {
        const result = await (target.execute as (...args: unknown[]) => Promise<unknown>)(...args);
        const stmt = args[0]; if (typeof stmt === "object" && stmt !== null && "sql" in stmt && String(stmt.sql).includes("FROM gateway_acp_context_aliases")) change();
        return result;
      };
      const value = Reflect.get(target, key); return typeof value === "function" ? value.bind(target) : value;
    } });
    const registry = makeAcpSessionRegistry({ ...f.deps, db });
    await expect(registry.resolve(alias, binding)).rejects.toThrow("ACP context registry unavailable or denied");
  }
});

it("uses real request authorization and refuses a canonical grant removed during the awaited lookup", async () => {
  const f = await fixture();
  await applyGatewayDurableTestSchema(f.db);
  await seedTestIdentity(f.db, {
    agentId: "agent",
    name: "agent",
    tier: "agent",
    metadataJson: '{"ownerAgentId":"native-owner","accessGrants":[{"principalAgentId":"reader","principalName":"reader","principalProject":"default","role":"co_owner"}]}',
    updatedAt: 1,
  });
  await seedTestRuntime(f.db, {
    runtimeId: "runtime",
    agentId: "agent",
    sessionId: "session",
    harness: "other",
    mode: "headless",
    status: "online",
    updatedAt: 1,
  });
  const scopes = ["agent:read", "message:send", "agent:configure"];
  const token = await issueBearerToken({ actor: { name: "reader", project: "default", agentId: "reader", kind: Kind.Agent, tier: Tier.Agent, credentialFacet: "machine", scopes }, scopes }, { db: f.db, now: () => 10_000 });
  const request = new Request("http://localhost/acp", { headers: { authorization: `Bearer ${token.accessToken}` } });
  const resolveOwner = makeAcpContextOwnerResolver({ db: async () => f.db, canonicalDb: async () => f.db, authMode: "remote", now: () => 10_000, storeInstanceId: async () => f.deps.storeInstanceId });
  const authorize = async (target: AcpContextBinding, operation: "register" | "resolve") => {
    const current = await resolveOwner(request, { agentId: target.agentId, runtimeId: target.runtimeId, sessionId: target.sessionId }, operation === "register" ? "connect" : "read");
    // Backend/native generation remain synthetic repository evidence, not an
    // adapter attestation or a claim that a restored native context exists.
    return { owner: current.owner, binding: { ...current.binding, backendId: binding.backendId, nativeOwnerGeneration: binding.nativeOwnerGeneration } };
  };
  const alias = await makeAcpSessionRegistry({ ...f.deps, authorize }).register(descriptor);
  expect((await makeAcpSessionRegistry({ ...f.deps, authorize }).resolve(alias, binding)).owner.id).toBe(token.familyId);
  const db = new Proxy(f.db, { get(target, key) {
    if (key === "execute") return async (stmt: InStatement) => {
      const result = await target.execute(stmt);
      if (typeof stmt !== "string" && stmt.sql.includes("FROM gateway_acp_context_aliases")) await target.execute(`UPDATE identities_metadata_v1 SET metadata_json='{"ownerAgentId":"native-owner"}'`);
      return result;
    };
    const value = Reflect.get(target, key); return typeof value === "function" ? value.bind(target) : value;
  } });
  await expect(makeAcpSessionRegistry({ ...f.deps, db, authorize }).resolve(alias, binding)).rejects.toThrow("ACP context registry unavailable or denied");
  expect(await rows(f.db)).toHaveLength(1);
});

it.each(["before", "after"] as const)("denies disclosure when authority is removed %s commit; same owner recovers exact retained alias", async when => {
  const f = await fixture();
  const events: string[] = [];
  let nativeCalls = 0;
  // Poison unknown callback fields are rejected rather than persisted/called.
  // The metadata repository accepts no native operation dependency at all.
  await expect(f.registry.register({ ...descriptor, nativeOperation: () => { nativeCalls++; } } as AcpNativeContextDescriptor)).rejects.toThrow();
  const db = new Proxy(f.db, { get(target, key) {
    if (key === "transaction") return async () => {
      const tx = await target.transaction("write");
      return new Proxy(tx, { get(t, k) {
        if (k === "execute") return async (stmt: InStatement) => {
          const result = await t.execute(stmt);
          if (typeof stmt !== "string" && stmt.sql.includes("INSERT INTO gateway_acp_context_aliases")) {
            events.push("inserted");
            if (when === "before") { f.grant(false); events.push("authority-lost"); }
          }
          return result;
        };
        if (k === "commit") return async () => {
          events.push("commit-start"); await t.commit(); events.push("committed");
          if (when === "after") { f.grant(false); events.push("authority-lost"); }
        };
        const value = Reflect.get(t, k); return typeof value === "function" ? value.bind(t) : value;
      } });
    };
    const value = Reflect.get(target, key); return typeof value === "function" ? value.bind(target) : value;
  } });
  await expect(makeAcpSessionRegistry({ ...f.deps, db }).register(descriptor)).rejects.toThrow("ACP context registry unavailable or denied");
  expect(events).toEqual(when === "before" ? ["inserted", "authority-lost", "commit-start", "committed"] : ["inserted", "commit-start", "committed", "authority-lost"]);
  expect(nativeCalls).toBe(0);
  const committed = await rows(f.db); expect(committed).toHaveLength(1);
  await expect(f.registry.resolve(String(committed[0]?.alias), binding)).rejects.toThrow("ACP context registry unavailable or denied");
  f.grant(true); const alias = await f.registry.register(descriptor);
  expect(alias).toBe(committed[0]?.alias); expect(await rows(f.db)).toEqual(committed);
  expect((await f.registry.resolve(alias, binding)).owner).toEqual(owner);
  expect(nativeCalls).toBe(0);
});

it("rolls back failed inserts and ignored writes without partial alias metadata or secret errors", async () => {
  const f = await fixture();
  for (const action of ["RAISE(ABORT,'private-native-context credential')", "RAISE(IGNORE)"]) {
    await f.db.execute(`CREATE TRIGGER reject_context BEFORE INSERT ON gateway_acp_context_aliases BEGIN SELECT ${action}; END`);
    await expect(f.registry.register(descriptor)).rejects.toThrow("ACP context registry unavailable or denied");
    expect(await rows(f.db)).toHaveLength(0); await f.db.execute("DROP TRIGGER reject_context");
  }
  expect(await f.registry.register(descriptor)).toMatch(/^acp_/);
});

it.each([
  ["agentId", ""], ["backendId", "x".repeat(257)], ["runtimeId", " leading"], ["sessionId", "line\nbreak"],
  ["nativeOwnerGeneration", 7], ["nativeContextId", { secret: "never-serialize" }], ["nativeContextId", "x".repeat(1025)],
  ["provenance", "invisible\u200bcontrol"], ["provenance", null], ["prompt", "never-store-this-secret"],
])("rejects invalid or unknown descriptor field %s before persistence without echoing values", async (key, value) => {
  const f = await fixture();
  await expect(f.registry.register({ ...descriptor, [String(key)]: value } as AcpNativeContextDescriptor)).rejects.toThrow("ACP context registry unavailable or denied");
  expect(await rows(f.db)).toHaveLength(0);
});

it("pins copied inputs across awaits and never stores callbacks, gateway_credentials or unknown fields", async () => {
  const f = await fixture(); const mutable = { ...descriptor };
  const registry = makeAcpSessionRegistry({ ...f.deps, authorize: async (target, operation) => {
    mutable.nativeContextId = "mutated-secret"; return f.deps.authorize(target, operation);
  } });
  const alias = await registry.register(mutable);
  expect((await registry.resolve(alias, binding)).descriptor.nativeContextId).toBe(descriptor.nativeContextId);
  const columns = (await f.db.execute("PRAGMA table_info(gateway_acp_context_aliases)")).rows.map(r => r.name);
  expect(columns).toEqual(["alias", "owner_namespace", "owner_id", "project", "agent_id", "backend_id", "runtime_id", "session_id", "native_owner_generation", "native_context_id", "provenance", "created_at"]);
});

it("binds local ownership to this store instance and fails closed on replaced/corrupt/unavailable store", async () => {
  const f = await fixture(); f.setOwner({ namespace: "local-store", id: "aci_11111111-1111-4111-8111-111111111111", project: "default" });
  await expect(f.registry.register(descriptor)).rejects.toThrow();
  f.setOwner(owner); const alias = await f.registry.register(descriptor);
  await f.db.execute("UPDATE gateway_acp_context_instance SET instance_id='aci_22222222-2222-4222-8222-222222222222'");
  await expect(f.registry.resolve(alias, binding)).rejects.toThrow();
  await expect(f.registry.register(descriptor)).rejects.toThrow();
  f.db.close(); await expect(f.registry.resolve(alias, binding)).rejects.toThrow("ACP context registry unavailable or denied");
});

it("validates stored descriptor metadata before returning it, even when schema marker is intact", async () => {
  const f = await fixture(); const alias = await f.registry.register(descriptor);
  await f.db.execute("UPDATE gateway_acp_context_aliases SET native_context_id=char(10)");
  await expect(f.registry.resolve(alias, binding)).rejects.toThrow("ACP context registry unavailable or denied");
});
