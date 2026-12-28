// @vitest-environment node
import { afterEach, expect, it } from "vitest";
import { createClient, type Client } from "@libsql/client";
import { migrateGatewayStore } from "../store/migrations";
import { applyGatewayDurableTestSchema, seedTestIdentity, seedTestRuntime } from "../store/tests/durableTestSchema";
import { registerHuman } from "../identity/human";
import { issueOperatorBearerToken, refreshBearerToken } from "../identity/bearer";
import type { CommandIntentSender } from "../api/http";
import { makeAcpContextOwnerResolver } from "./contextOwner";
import { TEST_LOCAL_OPERATOR_TOKEN, testLocalOperatorDeps } from "../../test/localOperator";

const clients: Client[] = [];
afterEach(() => { for (const db of clients.splice(0)) db.close(); });
const binding = { agentId: "target", sessionId: "session", runtimeId: "runtime" };
const instance = "aci_11111111-1111-4111-8111-111111111111";
const request = (cookie?: string, bearer?: string, browser = true) => new Request("http://localhost/acp", { headers: {
  ...(cookie === undefined ? {} : { cookie: `nexus_human=${cookie}; nexus_csrf=proof` }),
  ...(bearer === undefined ? {} : { authorization: bearer }),
  ...(browser ? { origin: "http://localhost", "sec-websocket-protocol": "nexus-csrf.proof" } : {}),
} });
async function fixture() {
  const db = createClient({ url: ":memory:" }); clients.push(db); await migrateGatewayStore(db); await applyGatewayDurableTestSchema(db);
  await seedTestIdentity(db, { agentId: "target", name: "target", tier: "agent", metadataJson: "{}", updatedAt: 1 });
  await seedTestRuntime(db, { runtimeId: "runtime", agentId: "target", sessionId: "session", harness: "other", mode: "headless", status: "online", updatedAt: 1 });
  let time = 10_000; let serial = 0;
  const deps = { db: async () => db, canonicalDb: async () => db, authMode: "remote" as const, now: () => time, storeInstanceId: async () => instance };
  const login = (name = "human") => registerHuman({ name, password: "disposable-test-password" }, {
    db, now: deps.now, genId: () => `owner_${++serial}`,
    commands: { submit: async () => ({ sessionId: "human-session" }) } as unknown as CommandIntentSender,
  });
  const issue = (project = "default") => issueOperatorBearerToken({ name: "human", project, scopes: ["agent:read", "message:send", "agent:configure"] }, { db, now: deps.now });
  return { db, deps, login, issue, setTime: (v: number) => { time = v; }, resolve: makeAcpContextOwnerResolver(deps) };
}

it("keys repeated human logins by persisted account principal, not login cookie or display name", async () => {
  const f = await fixture(); const a = await f.login(); const b = await f.login(); const c = await f.login("other");
  const owner = (await f.resolve(request(a.cookieToken), binding, "connect")).owner;
  expect(owner).toEqual({ namespace: "human", id: a.principalId, project: "default" });
  expect((await f.resolve(request(b.cookieToken), binding, "connect")).owner).toEqual(owner);
  expect((await f.resolve(request(c.cookieToken), binding, "connect")).owner).not.toEqual(owner);
  expect(JSON.stringify(owner)).not.toContain(a.cookieToken);
});

it.each(["principal", "account", "project", "mapping"])("refuses inconsistent human %s binding", async corrupt => {
  const f = await fixture(); const a = await f.login();
  const sql = { principal: "UPDATE gateway_human_session SET principal_id='h_wrong'", account: "UPDATE gateway_human_session SET human_user_id='hu_wrong'", project: "UPDATE gateway_human_session SET project='wrong'", mapping: "DELETE FROM gateway_principal_aliases" }[corrupt]!;
  await f.db.execute(sql);
  await expect(f.resolve(request(a.cookieToken), binding, "connect")).rejects.toThrow("ACP context authority unavailable or denied");
});

it("uses validated bearer family; refresh preserves it but an independent same-name family does not", async () => {
  const f = await fixture(); const a = await f.issue(); const b = await f.issue();
  const owner = (await f.resolve(request(undefined, `Bearer ${a.accessToken}`), binding, "connect")).owner;
  expect(owner).toEqual({ namespace: "bearer-family", id: a.familyId, project: "default" });
  expect((await f.resolve(request(undefined, `Bearer ${b.accessToken}`), binding, "connect")).owner).not.toEqual(owner);
  const next = await refreshBearerToken(a.refreshToken, { db: f.db, now: f.deps.now });
  expect((await f.resolve(request(undefined, `Bearer ${next.accessToken}`), binding, "connect")).owner).toEqual(owner);
  await expect(f.resolve(request(undefined, `Bearer ${a.accessToken}`), binding, "connect")).rejects.toThrow();
  f.setTime(next.expiresAt);
  await expect(f.resolve(request(undefined, `Bearer ${next.accessToken}`), binding, "connect")).rejects.toThrow();
  f.setTime(10_000); await f.db.execute({ sql: "UPDATE gateway_credentials SET revoked_at=1 WHERE credential_id=?", args: [next.tokenId] });
  await expect(f.resolve(request(undefined, `Bearer ${next.accessToken}`), binding, "connect")).rejects.toThrow();
});

it("retains cookie precedence, bearer fallback, strict explicit rejection, and browser checks", async () => {
  const f = await fixture(); const h = await f.login(); const b = await f.issue();
  expect((await f.resolve(request(h.cookieToken, "Bearer invalid"), binding, "connect")).owner.namespace).toBe("human");
  expect((await f.resolve(request("invalid", `Bearer ${b.accessToken}`), binding, "connect")).owner.namespace).toBe("bearer-family");
  for (const r of [request(h.cookieToken, undefined, false), request(h.cookieToken, undefined, true), request("invalid"), request(undefined, "Basic invalid")]) {
    if (r.headers.get("cookie")?.includes(h.cookieToken) && r.headers.has("origin")) r.headers.delete("sec-websocket-protocol");
    await expect(f.resolve(r, binding, "connect")).rejects.toThrow();
  }
});

it("requires explicit trusted local mode and durable instance; never accepts ambient marker fallback", async () => {
  const f = await fixture();
  // The local operator (Lens, the CLI) presents its daemon token since T-1108 Part B.
  const operator = () => {
    const r = request();
    r.headers.set("x-nexus-operator-token", TEST_LOCAL_OPERATOR_TOKEN);
    return r;
  };
  const localDeps = { ...f.deps, ...testLocalOperatorDeps, authMode: "local" as const };
  const local = makeAcpContextOwnerResolver(localDeps);
  expect((await local(operator(), binding, "connect")).owner).toEqual({ namespace: "local-store", id: instance, project: "default" });
  const other = makeAcpContextOwnerResolver({ ...localDeps, storeInstanceId: async () => "aci_22222222-2222-4222-8222-222222222222" });
  expect((await other(operator(), binding, "connect")).owner).not.toEqual((await local(operator(), binding, "connect")).owner);
  await expect(local(request("invalid"), binding, "connect")).rejects.toThrow();
  await expect(local(request(), binding, "connect")).rejects.toThrow();
  await expect(f.resolve(request(), binding, "connect")).rejects.toThrow();
  await expect(makeAcpContextOwnerResolver({ ...localDeps, storeInstanceId: async () => "local-operator" })(operator(), binding, "connect")).rejects.toThrow();
});

it("does not turn ownership into scope/target access and sanitizes unavailable-store failures", async () => {
  const f = await fixture(); const b = await f.issue();
  await f.db.execute("UPDATE gateway_credentials SET scopes_json='[\"agent:read\"]', metadata_json=json_set(metadata_json,'$.actor_kind','local.agent','$.actor_tier','agent') WHERE kind='bearer'");
  await expect(f.resolve(request(undefined, `Bearer ${b.accessToken}`), binding, "connect")).rejects.toThrow();
  await expect(f.resolve(request(undefined, `Bearer ${b.accessToken}`), binding, "read")).rejects.toThrow();
  const broken = makeAcpContextOwnerResolver({ ...f.deps, db: async (): Promise<Client> => { throw new Error("secret credential store path"); } });
  await expect(broken(request(undefined, `Bearer ${b.accessToken}`), binding, "read")).rejects.toThrow("ACP context authority unavailable or denied");
});
