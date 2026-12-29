// @vitest-environment node
import { afterEach, expect, it } from "vitest";
import { createClient, type Client } from "@libsql/client";
import { migrateGatewayStore } from "../store/migrations";
import { applyGatewayDurableTestSchema } from "../../test/domain2DurableTestDb";
import { seedTestIdentity, seedTestRuntime } from "../store/tests/durableTestSchema";
import { issueBearerToken } from "../identity/bearer";
import { registerHuman } from "../identity/human";
import type { CommandIntentSender } from "../api/http";
import { Kind, Tier } from "@shared/types";
import { makeAcpAuthorizer, sameAcpPrincipal } from "./authority";

const databases: Client[] = [];
afterEach(() => { for (const db of databases.splice(0)) db.close(); });
const scopes = ["agent:read", "message:send", "agent:configure"];
const selector = { agentId: "a_target", sessionId: "s_target" };
async function fixture() {
  const db = createClient({ url: ":memory:" }); databases.push(db); await migrateGatewayStore(db); await applyGatewayDurableTestSchema(db);
  await seedTestIdentity(db, { agentId: "a_target", name: "target", tier: "agent", metadataJson: '{"ownerAgentId":"a_owner"}', updatedAt: 1 });
  await seedTestRuntime(db, { runtimeId: "r_target", agentId: "a_target", sessionId: "s_target", harness: "claude", mode: "headless", status: "online", updatedAt: 1 });
  const deps = { db: async () => db, canonicalDb: async () => db, authMode: "remote" as const, now: () => 10_000 };
  const authorize = makeAcpAuthorizer(deps);
  const token = async (actor = "a_owner", allowed = scopes) => (await issueBearerToken({ actor: {
    name: actor, project: "default", agentId: actor, kind: Kind.Agent, tier: Tier.Agent, scopes: allowed, credentialFacet: "machine",
  }, scopes: allowed }, { db, now: deps.now })).accessToken;
  const request = async (actor = "a_owner", allowed = scopes) => new Request("http://localhost/api/v1/agents/a_target/acp", { headers: { authorization: `Bearer ${await token(actor, allowed)}` } });
  return { db, deps, authorize, token, request };
}

it("returns private current caller and exact runtime binding, not a public response", async () => {
  const f = await fixture();
  const result = await f.authorize(await f.request(), selector, "connect");
  expect(result.binding).toEqual({ ...selector, runtimeId: "r_target" });
  expect(result.caller.agentId).toBe("a_owner");
});

it("bootstrap needs canonical admin plus all control scopes and explicit creation attach scope", async () => {
  const f=await fixture();
  const all=[...scopes,'agent:admin','agent:attach'];
  await expect(f.authorize(await f.request('a_owner',all),selector,'bootstrap')).rejects.toMatchObject({status:403});
  const token=async (allowed:string[]) => (await issueBearerToken({actor:{name:'operator',project:'default',agentId:'operator',kind:Kind.Human,tier:Tier.Admin,scopes:allowed,credentialFacet:'machine'},scopes:allowed},{db:f.db,now:f.deps.now})).accessToken;
  const request=async (allowed:string[]) => new Request('http://localhost/api/v1/agents/a_target/acp?expectedSessionId=s_target&intent=initial-launch-authentication',{headers:{authorization:`Bearer ${await token(allowed)}`}});
  for (const missing of all) {
    await expect(f.authorize(await request(all.filter(scope=>scope!==missing)),selector,'bootstrap-create')).rejects.toMatchObject({status:403});
  }
  const admitted=await f.authorize(await request(all),selector,'bootstrap-create');
  expect(admitted.caller.tier).toBe(Tier.Admin);
  await f.db.execute("UPDATE gateway_credentials SET scopes_json='[\"agent:read\",\"message:send\",\"agent:configure\",\"agent:attach\"]' WHERE kind='bearer'");
  // Every check rereads the current token row, not the earlier admitted caller object.
  const current=await request(all);
  await f.authorize(current,selector,'bootstrap');
  await f.db.execute("UPDATE gateway_credentials SET scopes_json='[\"agent:read\"]' WHERE kind='bearer'");
  await expect(f.authorize(current,selector,'bootstrap')).rejects.toMatchObject({status:403});
});

it("requires method scopes as well as current control ownership", async () => {
  const f = await fixture();
  await expect(f.authorize(await f.request("a_owner", ["agent:read"]), selector, "connect")).rejects.toMatchObject({ status: 403 });
  await expect(f.authorize(await f.request("a_foreign"), selector, "prompt")).rejects.toMatchObject({ status: 403 });
  await expect(f.authorize(await f.request("a_owner", ["agent:read", "message:send"]), selector, "respond")).rejects.toMatchObject({ status: 403 });
  expect((await f.authorize(await f.request("a_owner", ["agent:read", "message:send"]), selector, "prompt")).binding).toEqual({ ...selector, runtimeId: "r_target" });
});

it.each(["agent:read", "message:send", "agent:configure", "agent:attach"])("does not authorize conversation creation without %s", async missing => {
  const f = await fixture();
  const allowed = [...scopes, "agent:attach"].filter(scope => scope !== missing);
  await expect(f.authorize(await f.request("a_owner", allowed), selector, "create")).rejects.toMatchObject({ status: 403 });
});

it("requires current control ownership as well as creation scopes", async () => {
  const f = await fixture(); const allowed = [...scopes, "agent:attach"];
  await expect(f.authorize(await f.request("a_foreign", allowed), selector, "create")).rejects.toMatchObject({ status: 403 });
  const request = await f.request("a_owner", allowed);
  const authority = await f.authorize(request, selector, "create");
  expect(authority.binding).toEqual({ ...selector, runtimeId: "r_target" });
  await f.db.execute(`UPDATE identities_metadata_v1 SET metadata_json='{"ownerAgentId":"successor-owner"}'`);
  await expect(f.authorize(request, authority.binding, "create")).rejects.toMatchObject({ status: 403 });
});

it("allows viewer reads but not control and rereads changed grants", async () => {
  const f = await fixture();
  await f.db.execute(`UPDATE identities_metadata_v1 SET metadata_json='{"ownerAgentId":"a_owner","accessGrants":[{"principalAgentId":"a_viewer","principalName":"viewer","principalProject":"default","role":"viewer"}]}'`);
  const request = await f.request("a_viewer");
  expect((await f.authorize(request, selector, "read")).binding.agentId).toBe("a_target");
  await expect(f.authorize(request, selector, "connect")).rejects.toMatchObject({ status: 403 });
  await f.db.execute(`UPDATE identities_metadata_v1 SET metadata_json='{"ownerAgentId":"a_owner"}'`);
  await expect(f.authorize(request, selector, "read")).rejects.toMatchObject({ status: 403 });
});

it("never follows a binding replacement on an existing channel", async () => {
  const f = await fixture(); const request = await f.request();
  const before = await f.authorize(request, selector, "connect");
  await f.db.execute("UPDATE core_shared_runtime_status_v1 SET runtime_id='r_successor'");
  await expect(f.authorize(request, before.binding, "prompt")).rejects.toMatchObject({ status: 409 });
  await expect(f.authorize(request, { ...selector, sessionId: "missing" }, "read")).rejects.toMatchObject({ status: 404 });
});

it("pins credential identity so a later successful fallback is not the same connection principal", async () => {
  const f = await fixture(); let id = 0;
  const login = await registerHuman({ name: "human", password: "disposable-password" }, {
    db: f.db, now: f.deps.now, genId: () => `acp_auth_${++id}`,
    commands: { submit: async () => ({ sessionId: "s_human" }) } as unknown as CommandIntentSender,
  });
  const request = new Request("http://localhost/api/v1/agents/a_target/acp", { headers: {
    cookie: `nexus_human=${login.cookieToken}; nexus_csrf=proof`, origin: "http://localhost",
    "sec-websocket-protocol": "nexus-csrf.proof", authorization: `Bearer ${await f.token()}`,
  } });
  const before = await f.authorize(request, selector, "connect");
  expect(sameAcpPrincipal(before.caller, before.caller)).toBe(true);
  await f.db.execute("DELETE FROM gateway_human_session");
  const after = await f.authorize(request, selector, "connect");
  expect(sameAcpPrincipal(before.caller, after.caller)).toBe(false);
});

it("requires real browser origin/CSRF proof rather than an arbitrary header", async () => {
  const f = await fixture(); let id = 0;
  const login = await registerHuman({ name: "human", password: "disposable-password" }, {
    db: f.db, now: f.deps.now, genId: () => `acp_csrf_${++id}`,
    commands: { submit: async () => ({ sessionId: "s_human" }) } as unknown as CommandIntentSender,
  });
  const variants: Record<string, string>[] = [{}, { origin: "http://other.invalid" }, { origin: "http://localhost", "x-nexus-csrf": "proof" }];
  for (const extra of variants) {
    const request = new Request("http://localhost/api/v1/agents/a_target/acp", { headers: { cookie: `nexus_human=${login.cookieToken}; nexus_csrf=proof`, ...extra } });
    await expect(f.authorize(request, selector, "connect")).rejects.toMatchObject({ status: 403 });
  }
});

it("does not resolve ambient local operator from explicit rejected gateway_credentials", async () => {
  const f = await fixture(); const authorize = makeAcpAuthorizer({ ...f.deps, authMode: "local" });
  await expect(authorize(new Request("http://localhost/api/v1/agents/a_target/acp", { headers: { cookie: "nexus_human=invalid" } }), selector, "connect")).rejects.toMatchObject({ status: 401 });
  const signal = AbortSignal.abort();
  await expect(authorize(await f.request(), selector, "connect", signal)).rejects.toBeDefined();
});

it("does not expose store errors through the channel authorizer", async () => {
  const f = await fixture();
  const authorize = makeAcpAuthorizer({ ...f.deps, canonicalDb: async (): Promise<Client> => { throw new Error("private store path and contents"); } });
  try { await authorize(await f.request(), selector, "connect"); expect.fail("must reject"); }
  catch (error) { expect(error).toMatchObject({ status: 503 }); expect(String(error)).not.toContain("private store"); }
});

it.each(['{"ownerSessionId":"s_owner"}', '{}'])("never treats missing display/agent owner as open control: %s", async metadata => {
  const f = await fixture();
  await f.db.execute({ sql: "UPDATE identities_metadata_v1 SET metadata_json=?", args: [metadata] });
  await expect(f.authorize(await f.request("a_foreign"), selector, "connect")).rejects.toMatchObject({ status: 403 });
  await expect(f.authorize(await f.request("a_foreign"), selector, "read")).rejects.toMatchObject({ status: 403 });
  expect((await f.authorize(await f.request("a_target"), selector, "connect")).binding.agentId).toBe("a_target");
});

it("permits the exact session owner but not a display-name substitute", async () => {
  const f = await fixture();
  await f.db.execute(`UPDATE identities_metadata_v1 SET metadata_json='{"owner":"a_foreign","ownerSessionId":"s_owner"}'`);
  const token = await issueBearerToken({ actor: { name: "session-owner", project: "default", sessionId: "s_owner", kind: Kind.Agent, tier: Tier.Agent, scopes, credentialFacet: "machine" }, scopes }, { db: f.db, now: f.deps.now });
  const request = new Request("http://localhost/api/v1/agents/a_target/acp", { headers: { authorization: `Bearer ${token.accessToken}` } });
  expect((await f.authorize(request, selector, "connect")).binding.agentId).toBe("a_target");
  await expect(f.authorize(await f.request("a_foreign"), selector, "connect")).rejects.toMatchObject({ status: 403 });
});

it("rejects display-name-only owner metadata and requires a durable owner identity", async () => {
  const f = await fixture(); const request = await f.request();
  await f.db.execute(`UPDATE identities_metadata_v1 SET metadata_json='{"owner":"a_owner","ownerProject":"default"}'`);
  await expect(f.authorize(request, selector, "connect")).rejects.toMatchObject({ status: 403 });
  await f.db.execute(`UPDATE identities_metadata_v1 SET metadata_json='{"owner":"a_owner","ownerAgentId":"a_owner","ownerProject":"default"}'`);
  expect((await f.authorize(request, selector, "connect")).binding.agentId).toBe("a_target");
  await f.db.execute(`UPDATE identities_metadata_v1 SET metadata_json='{"owner":"a_owner","ownerAgentId":"a_durable","ownerProject":"default"}'`);
  await expect(f.authorize(request, selector, "connect")).rejects.toMatchObject({ status: 403 });
});

it("send-now (operator-control) admits only a human operator, never an owning agent", async () => {
  const f = await fixture();
  const owner = await f.request("a_owner", ["agent:read", "message:send"]);
  // The owning agent may prompt, but may not press the harness send-now key.
  await f.authorize(owner, selector, "prompt");
  await expect(f.authorize(await f.request("a_owner", ["agent:read", "message:send"]), selector, "operator-control")).rejects.toMatchObject({ status: 403 });
  const humanToken = (await issueBearerToken({ actor: { name: "operator", project: "default", kind: Kind.Human, tier: Tier.Admin, scopes, credentialFacet: "machine" }, scopes }, { db: f.db, now: f.deps.now })).accessToken;
  const human = new Request("http://localhost/api/v1/agents/a_target/acp", { headers: { authorization: `Bearer ${humanToken}` } });
  expect((await f.authorize(human, selector, "operator-control")).caller.kind).toBe(Kind.Human);
});
