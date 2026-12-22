// @vitest-environment node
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
import { gatewayPushEvents } from "@server/agui/pushEventsBus.mjs";
import { COMMAND_KINDS } from "@server/command/ingress";
import { gatewayChangeBus } from "@server/store/changeBus";
import {
  handleMemberEvents,
  publishMcpHubChange,
  resetMcpGrantsRevisionWatermarkForTests,
} from "@server/stream/memberEvents";
import { Kind, Locality, Tier } from "@shared/types";
import { makeDispatch as makeApiDispatch } from "../../routes/api/v1/$";

const NOW = 1_000_000;
const OPERATOR: GatewayCallerIdentity = {
  name: "owner",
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
  ["GET", "/mcp/grants/global"],
  ["POST", "/mcp/grants/global", { target: "playwright", enabled: false }],
  ["POST", "/mcp/grants/migrate-authority", { externalGrants: [] }],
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
  const submit = vi.fn(
    async (kind: string, payload: unknown): Promise<Record<string, unknown>> => ({
      ok: true,
      kind,
      payload,
    }),
  );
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

describe("/api/v1/mcp/grants thin Nexus pass-through", () => {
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

  it("forwards all six routes for a privileged agent (local Admin-tier agent, own credential)", async () => {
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

    const globalList = await f.rest("GET", "/mcp/grants/global", op);
    expect(globalList.status).toBe(200);
    expect(globalList.body).toEqual({
      ok: true,
      kind: COMMAND_KINDS.mcpHubGlobal,
      payload: {},
    });

    const setGlobal = await f.rest("POST", "/mcp/grants/global", op, {
      target: "playwright/browser_click",
      enabled: false,
      note: "kill switch",
      expectedRevision: 2,
    });
    expect(setGlobal.status).toBe(200);
    expect(setGlobal.body).toEqual({
      ok: true,
      kind: COMMAND_KINDS.mcpHubSetGlobal,
      payload: {
        target: "playwright/browser_click",
        enabled: false,
        note: "kill switch",
        expectedRevision: 2,
      },
    });

    const migrate = await f.rest("POST", "/mcp/grants/migrate-authority", op, {
      externalGrants: [
        { agent: "alice", target: "playwright", effect: "allow", source: "role:qa" },
      ],
    });
    expect(migrate.status).toBe(200);
    expect(migrate.body).toEqual({
      ok: true,
      kind: COMMAND_KINDS.mcpHubMigrateAuthority,
      payload: {
        externalGrants: [
          { agent: "alice", target: "playwright", effect: "allow", source: "role:qa" },
        ],
      },
    });

    // Strict validation negatives.
    expect((await f.rest("POST", "/mcp/grants/grant", op, { agent: "alice", target: "playwright", extra: 1 })).status).toBe(400);
    expect((await f.rest("POST", "/mcp/grants/global", op, { target: "playwright", enabled: "no" })).status).toBe(400);
    expect((await f.rest("POST", "/mcp/grants/migrate-authority", op, { externalGrants: [{ agent: "alice", target: "playwright", effect: "invalid" }] })).status).toBe(400);
    expect((await f.rest("GET", "/mcp/grants/effective", op)).status).toBe(400);
    expect((await f.rest("GET", "/mcp/grants/audit?limit=201", op)).status).toBe(400);
  });

  it("pushes mcp-grants over /api/v1/members/events only on real state changes, deduplicating REST + daemon push by revision", async () => {
    resetMcpGrantsRevisionWatermarkForTests(gatewayChangeBus);
    const f = await fixture();
    const op = await f.token(OPERATOR);
    // Wire the same daemon-push handler that headless.ts mounts so BOTH paths are active.
    const unregisterDaemon = gatewayPushEvents.registerMcpHubChangedHandler((payload) => {
      publishMcpHubChange(
        payload.scope === "tools" ? "tools" : "grants",
        payload.revision,
        gatewayChangeBus,
      );
    });
    const sseAbort = new AbortController();
    const sseRes = handleMemberEvents(
      new Request("http://127.0.0.1/api/v1/members/events", { signal: sseAbort.signal }),
      { changeBus: gatewayChangeBus, debounceMs: 5, heartbeatIntervalMs: 60_000 },
    );
    const reader = sseRes.body!.getReader();
    const decoder = new TextDecoder();
    try {
      expect(decoder.decode((await reader.read()).value)).toContain('"roster.ready"');

      // No-op grant (changed: false) must NOT bump mcp-grants revision.
      const revBefore = gatewayChangeBus.revision("mcp-grants");
      f.submit.mockResolvedValueOnce({ revision: 1, changed: false });
      expect((await f.rest("POST", "/mcp/grants/grant", op, { agent: "alice", target: "playwright" })).status).toBe(200);
      expect(gatewayChangeBus.revision("mcp-grants")).toBe(revBefore);

      // No-op reset (removedCount: 0) must NOT bump mcp-grants revision.
      f.submit.mockResolvedValueOnce({ revision: 1, removedCount: 0 });
      expect((await f.rest("POST", "/mcp/grants/reset", op, { agent: "alice" })).status).toBe(200);
      expect(gatewayChangeBus.revision("mcp-grants")).toBe(revBefore);

      // Both paths active (REST first, then daemon mcp_hub.changed for same revision 2):
      // MUST produce strictly ONE bus revision bump (not two!).
      f.submit.mockResolvedValueOnce({ revision: 2, changed: true });
      expect((await f.rest("POST", "/mcp/grants/grant", op, { agent: "alice", target: "playwright" })).status).toBe(200);
      expect(gatewayChangeBus.revision("mcp-grants")).toBe(revBefore + 1);
      gatewayPushEvents.notifyMcpHubChanged({ scope: "grants", revision: 2, agentId: "a_alice", op: "grants.set" });
      expect(gatewayChangeBus.revision("mcp-grants")).toBe(revBefore + 1);
      const chunk = decoder.decode((await reader.read()).value);
      expect(chunk).toContain('"roster.changed"');
      expect(chunk).toContain('"mcp-grants"');

      // Both paths active (daemon mcp_hub.changed arrives BEFORE REST response for revision 3):
      // MUST ALSO produce strictly ONE bus revision bump.
      f.submit.mockImplementationOnce(async () => {
        gatewayPushEvents.notifyMcpHubChanged({ scope: "grants", revision: 3, agentId: "a_alice", op: "grants.reset" });
        return { revision: 3, removedCount: 1 };
      });
      expect((await f.rest("POST", "/mcp/grants/reset", op, { agent: "alice" })).status).toBe(200);
      expect(gatewayChangeBus.revision("mcp-grants")).toBe(revBefore + 2);
      const chunk2 = decoder.decode((await reader.read()).value);
      expect(chunk2).toContain('"mcp-grants"');

      // Global disable (changed: false -> no bump; changed: true + scope: "global" -> single deduped bump).
      f.submit.mockResolvedValueOnce({ revision: 3, changed: false });
      expect((await f.rest("POST", "/mcp/grants/global", op, { target: "playwright", enabled: false })).status).toBe(200);
      expect(gatewayChangeBus.revision("mcp-grants")).toBe(revBefore + 2);

      f.submit.mockResolvedValueOnce({ revision: 4, changed: true });
      expect((await f.rest("POST", "/mcp/grants/global", op, { target: "playwright", enabled: false })).status).toBe(200);
      expect(gatewayChangeBus.revision("mcp-grants")).toBe(revBefore + 3);
      gatewayPushEvents.notifyMcpHubChanged({ scope: "global", revision: 4, op: "grants.set_global" });
      expect(gatewayChangeBus.revision("mcp-grants")).toBe(revBefore + 3);

      // Authority migration (importedCount: 0 -> no bump; importedCount > 0 -> bump).
      f.submit.mockResolvedValueOnce({ revision: 4, importedCount: 0 });
      expect((await f.rest("POST", "/mcp/grants/migrate-authority", op, { externalGrants: [] })).status).toBe(200);
      expect(gatewayChangeBus.revision("mcp-grants")).toBe(revBefore + 3);

      f.submit.mockResolvedValueOnce({ revision: 5, importedCount: 2 });
      expect((await f.rest("POST", "/mcp/grants/migrate-authority", op, { externalGrants: [] })).status).toBe(200);
      expect(gatewayChangeBus.revision("mcp-grants")).toBe(revBefore + 4);
    } finally {
      unregisterDaemon();
      sseAbort.abort();
      await reader.cancel().catch(() => {});
    }
  });
});
