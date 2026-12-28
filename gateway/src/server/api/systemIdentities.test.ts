// T-898 slice 2: operator-only Gateway routes that are thin proxies to the slice-1 daemon IPC
// `local.system.*` query methods.
import { beforeEach, describe, expect, it, vi } from "vitest";
import { seedDb } from "@drizzle/fixtures/seedDb";
import type { ReadDb } from "@drizzle/client";
import { Kind, Tier } from "@shared/types";
import { localOperatorCaller } from "@server/auth/webAuthMode";
import { handle, restCapabilityRoutes, type ApiDeps, type ApiRequest } from "./router";
import { GatewayError, type GatewayCallerIdentity } from "./http";
import { createClient, type Client } from "@libsql/client";
import { initSchema } from "@server/conversation/store";
import { currentScript } from "@server/identity/script";

const OPERATOR: GatewayCallerIdentity = {
  name: "operator",
  project: "default",
  sessionId: "s_op",
  runtimeId: "s_op",
  clientKey: "ck_op",
  kind: Kind.Human,
  tier: Tier.Admin,
  credentialFacet: "human",
  scopes: ["admin:*"],
};
const AGENT: GatewayCallerIdentity = { ...OPERATOR, kind: Kind.Agent, agentId: "a_agent" };
const DEVICE = { ...OPERATOR, devicePrincipal: { deviceId: "phone" } } as unknown as GatewayCallerIdentity;
const NON_ADMIN: GatewayCallerIdentity = { ...OPERATOR, tier: Tier.Agent };
const LOCAL_OPERATOR = localOperatorCaller("default", {
  env: {},
  homeDir: () => "/fixture/operator",
  readFile: () => "",
  userInfo: () => ({ username: "fixture-operator" }),
});

let db: ReadDb;
beforeEach(async () => {
  db = await seedDb();
});

function req(overrides: Partial<ApiRequest>): ApiRequest {
  return {
    method: "GET",
    path: "/api/v1/system-identities",
    query: {},
    headers: {},
    caller: LOCAL_OPERATOR,
    body: undefined,
    ...overrides,
  };
}

function depsWith(daemonQuery?: unknown): ApiDeps {
  return {
    db: () => db,
    commands: { submit: vi.fn(async () => ({})) } as never,
    credentialDb: async () => {
      const client = createClient({ url: ":memory:" });
      await initSchema(client);
      return client;
    },
    ...(daemonQuery ? { daemonQuery: daemonQuery as ApiDeps["daemonQuery"] } : {}),
  };
}

const LIST = [{ agentId: "a_1", name: "backup-job", state: "active", extra: { keep: true } }];
const SHOW = { agentId: "a_1", name: "backup-job", state: "active", activity: [{ event: "created", at: 1 }] };

describe("system identity routes proxy the daemon unchanged", () => {
  it("GET /system-identities calls local.system.list and returns the result as-is", async () => {
    const daemonQuery = vi.fn(async () => LIST);
    const res = await handle(req({}), depsWith(daemonQuery));
    expect(res.status).toBe(200);
    expect(res.body).toEqual(LIST);
    expect(daemonQuery).toHaveBeenCalledTimes(1);
    expect(daemonQuery).toHaveBeenCalledWith("local.system.list", {}, LOCAL_OPERATOR);
  });

  it("GET /system-identities/:name calls local.system.show with the decoded name", async () => {
    const daemonQuery = vi.fn(async () => SHOW);
    const res = await handle(
      req({ path: "/api/v1/system-identities/backup%20job" }),
      depsWith(daemonQuery),
    );
    expect(res.status).toBe(200);
    expect(res.body).toEqual(SHOW);
    expect(daemonQuery).toHaveBeenCalledWith("local.system.show", { name: "backup job" }, LOCAL_OPERATOR);
  });

  it("POST revoke and restore call the matching daemon methods", async () => {
    const revoked = { agentId: "a_1", name: "backup-job", state: "revoked", revokedCredentials: 1 };
    const restored = { agentId: "a_1", name: "backup-job", state: "active" };
    const daemonQuery = vi.fn(async (method: string) =>
      method === "local.system.revoke" ? revoked : restored);
    const r1 = await handle(
      req({ method: "POST", path: "/api/v1/system-identities/backup-job/revoke" }),
      depsWith(daemonQuery),
    );
    expect(r1.status).toBe(200);
    expect(r1.body).toEqual(revoked);
    expect(daemonQuery).toHaveBeenLastCalledWith("local.system.revoke", { name: "backup-job" }, LOCAL_OPERATOR);
    const r2 = await handle(
      req({ method: "POST", path: "/api/v1/system-identities/backup-job/restore" }),
      depsWith(daemonQuery),
    );
    expect(r2.status).toBe(200);
    expect(r2.body).toEqual(restored);
    expect(daemonQuery).toHaveBeenLastCalledWith("local.system.restore", { name: "backup-job" }, LOCAL_OPERATOR);
  });

  it("registers the four routes in the capability projection", () => {
    const routes = restCapabilityRoutes();
    for (const [method, path] of [
      ["GET", "/api/v1/system-identities"],
      ["GET", "/api/v1/system-identities/{name}"],
      ["POST", "/api/v1/system-identities/{name}/revoke"],
      ["POST", "/api/v1/system-identities/{name}/restore"],
    ] as const) {
      expect(routes.some((r) => r.method === method && r.path === path), `${method} ${path}`).toBe(true);
    }
  });

  it.each([
    { method: "GET", suffix: "", ipcMethod: "local.system.show" },
    { method: "POST", suffix: "/revoke", ipcMethod: "local.system.revoke" },
    { method: "POST", suffix: "/restore", ipcMethod: "local.system.restore" },
  ] as const)("$method :name$suffix accepts a long default script name returned by list", async ({
    method, suffix, ipcMethod,
  }) => {
    const name = "/home/worker/projects/egregore/labs/automation/fixtures/integration/desktop-platform/observability/presence-and-runtime/reporting/scripts/watch-status.py";
    expect(name.length).toBeGreaterThan(128);
    const system = { agentId: "a_script", name, state: "active" };
    const daemonQuery = vi.fn(async (query: string) => query === "local.system.list" ? [system] : system);
    const caller = LOCAL_OPERATOR;
    const route = "/api/v1/system-identities";
    const listed = await handle(req({ caller }), depsWith(daemonQuery));
    expect(listed.body).toEqual([system]);
    const res = await handle(
      req({ caller, method, path: `${route}/${encodeURIComponent(name)}${suffix}` }),
      depsWith(daemonQuery),
    );
    expect(res.status).toBe(200);
    expect(daemonQuery.mock.calls.at(-1)?.slice(0, 2)).toEqual([ipcMethod, { name }]);
  });

  it("passes the admitted local operator principal across the daemon query boundary", async () => {
    const caller = LOCAL_OPERATOR;
    const daemonQuery = vi.fn(async () => LIST);
    const res = await handle(req({ caller }), depsWith(daemonQuery));
    expect(res.status).toBe(200);
    expect(daemonQuery).toHaveBeenCalledExactlyOnceWith("local.system.list", {}, caller);
  });
});

describe("system identity routes are operator-only", () => {
  const targets: Array<Partial<ApiRequest>> = [
    { path: "/api/v1/system-identities" },
    { path: "/api/v1/system-identities/backup-job" },
    { method: "POST", path: "/api/v1/system-identities/backup-job/revoke" },
    { method: "POST", path: "/api/v1/system-identities/backup-job/restore" },
  ];

  it("refuses an unauthenticated request without calling the daemon", async () => {
    for (const target of targets) {
      const daemonQuery = vi.fn(async () => ({}));
      const res = await handle(req({ ...target, caller: undefined }), depsWith(daemonQuery));
      expect(res.status, JSON.stringify(target)).toBe(401);
      expect(daemonQuery).not.toHaveBeenCalled();
    }
  });

  it("refuses agents, device principals and non-admins without calling the daemon", async () => {
    for (const caller of [OPERATOR, AGENT, DEVICE, NON_ADMIN]) {
      for (const target of targets) {
        const daemonQuery = vi.fn(async () => ({}));
        const res = await handle(req({ ...target, caller }), depsWith(daemonQuery));
        expect(res.status, JSON.stringify(target)).toBe(403);
        expect(daemonQuery).not.toHaveBeenCalled();
      }
    }
  });
});

describe("system identity routes validate and map errors", () => {
  it("accepts a path name of 4096 bytes but rejects one beyond it, and long non-paths", async () => {
    const edge = `/${"d".repeat(4095)}`;
    const ok = vi.fn(async () => ({ name: edge }));
    const accepted = await handle(
      req({ path: `/api/v1/system-identities/${encodeURIComponent(edge)}` }), depsWith(ok),
    );
    expect(accepted.status).toBe(200);
    for (const bad of [`${edge}d`, `${"r".repeat(129)}/x`, `/a\u0007b${"p".repeat(200)}`, ` /${"p".repeat(200)}`]) {
      const daemonQuery = vi.fn(async () => ({}));
      const res = await handle(
        req({ path: `/api/v1/system-identities/${encodeURIComponent(bad)}` }), depsWith(daemonQuery),
      );
      expect(res.status, bad.slice(0, 20)).toBe(400);
      expect(daemonQuery).not.toHaveBeenCalled();
    }
  });

  it("rejects an invalid name with 400 before calling the daemon", async () => {
    const bad = ["%20", "a%0Ab", "a%00b", "x".repeat(129), "%20padded", "padded%20"];
    for (const name of bad) {
      for (const [method, suffix] of [["GET", ""], ["POST", "/revoke"], ["POST", "/restore"]] as const) {
        const daemonQuery = vi.fn(async () => ({}));
        const res = await handle(
          req({ method, path: `/api/v1/system-identities/${name}${suffix}` }),
          depsWith(daemonQuery),
        );
        expect(res.status, `${method} ${name}${suffix}`).toBe(400);
        expect(daemonQuery).not.toHaveBeenCalled();
      }
    }
  });

  it("is 503 when the daemon query transport is unavailable", async () => {
    const res = await handle(req({}), depsWith(undefined));
    expect(res.status).toBe(503);
  });

  it("maps daemon errors like the other daemonQuery handlers", async () => {
    for (const [code, status] of [[-32003, 404], [404, 404], [-32602, 400], [-32000, 502], [503, 503]] as const) {
      const daemonQuery = vi.fn(async () => { throw new GatewayError(code, "upstream fixture"); });
      const res = await handle(
        req({ method: "POST", path: "/api/v1/system-identities/backup-job/revoke" }),
        depsWith(daemonQuery),
      );
      expect(res.status, String(code)).toBe(status);
    }
    const plain = await handle(
      req({ path: "/api/v1/system-identities/backup-job" }),
      depsWith(async () => { throw new Error("private transport detail"); }),
    );
    // A plain transport failure is a 503, exactly as mapDaemonQueryError does for every handler.
    expect(plain.status).toBe(503);
  });
});

// T-1234: the Gateway, not the script, holds the daemon runtime credential. Ensure registers the
// identity's daemon session and hands the script one `nx_script_*` credential; revoke kills it.
describe("POST /system-identities/:name/ensure issues the Gateway script credential", () => {
  const FINGERPRINT = { path: "/opt/jobs/backup.py", sha256: "a".repeat(64) };
  const DAEMON_SECRET = "nxrc_daemon_runtime_secret_fixture";
  let credentialDb: Client;

  beforeEach(async () => {
    credentialDb = createClient({ url: ":memory:" });
    await initSchema(credentialDb);
  });

  function ensureDeps(daemonQuery: unknown, submit = vi.fn(async () => ({ sessionId: "s_script" }))) {
    return {
      deps: {
        ...depsWith(daemonQuery),
        commands: { submit } as never,
        credentialDb: async () => credentialDb,
      } as ApiDeps,
      submit,
    };
  }

  function ensureReq(overrides: Partial<ApiRequest> = {}): ApiRequest {
    return req({
      method: "POST",
      path: "/api/v1/system-identities/backup-job/ensure",
      body: { fingerprint: FINGERPRINT },
      ...overrides,
    });
  }

  it("registers the daemon session with the fresh runtime credential and returns only an nx_script token", async () => {
    const daemonQuery = vi.fn(async () => ({ agentId: "a_1", name: "backup-job", credential: DAEMON_SECRET }));
    const { deps, submit } = ensureDeps(daemonQuery);
    const res = await handle(ensureReq(), deps);
    expect(res.status).toBe(201);
    expect(daemonQuery).toHaveBeenCalledExactlyOnceWith(
      "local.system.ensure",
      { name: "backup-job", fingerprint: FINGERPRINT },
      LOCAL_OPERATOR,
    );
    expect(submit).toHaveBeenCalledTimes(1);
    const [kind, body] = submit.mock.calls[0] as unknown as [string, Record<string, unknown>];
    expect(kind).toBe("identity.register");
    expect(body).toMatchObject({
      agentId: "a_1",
      name: "backup-job",
      runtimeCredential: DAEMON_SECRET,
      tier: Tier.System,
      // The daemon grants tier system only to an app registration proving the identity's credential.
      kind: Kind.App,
    });
    expect(String(body.clientKey)).not.toBe("");
    const out = res.body as { agentId: string; name: string; token: string };
    expect(out).toMatchObject({ agentId: "a_1", name: "backup-job" });
    expect(out.token).toMatch(/^nx_script_/);
    expect(JSON.stringify(res.body)).not.toContain(DAEMON_SECRET);
    const principal = await currentScript(out.token, { db: credentialDb, now: Date.now });
    expect(principal).toMatchObject({
      agentId: "a_1",
      sessionId: "s_script",
      clientKey: body.clientKey,
      tier: Tier.System,
    });
  });

  it("reuses the live script session when the daemon has no new credential, and revokes the old token", async () => {
    const fresh = vi.fn(async () => ({ agentId: "a_1", name: "backup-job", credential: DAEMON_SECRET }));
    const first = ensureDeps(fresh);
    const before = (await handle(ensureReq(), first.deps)).body as { token: string };
    const again = vi.fn(async () => ({ agentId: "a_1", name: "backup-job" }));
    const second = ensureDeps(again);
    const res = await handle(ensureReq(), second.deps);
    expect(res.status).toBe(201);
    expect(second.submit).not.toHaveBeenCalled();
    const token = (res.body as { token: string }).token;
    expect(token).not.toBe(before.token);
    expect(await currentScript(before.token, { db: credentialDb, now: Date.now })).toBeNull();
    expect(await currentScript(token, { db: credentialDb, now: Date.now })).toMatchObject({
      sessionId: "s_script",
    });
  });

  it("is 409 without minting when the daemon has no new credential and no script session exists", async () => {
    const daemonQuery = vi.fn(async () => ({ agentId: "a_1", name: "backup-job" }));
    const { deps, submit } = ensureDeps(daemonQuery);
    const res = await handle(ensureReq(), deps);
    expect(res.status).toBe(409);
    expect(submit).not.toHaveBeenCalled();
    const rows = await credentialDb.execute("SELECT COUNT(*) AS n FROM gateway_credentials");
    expect(Number(rows.rows[0]?.n)).toBe(0);
  });

  it("refuses non-operators and bad bodies before calling the daemon", async () => {
    for (const caller of [undefined, OPERATOR, AGENT, DEVICE, NON_ADMIN]) {
      const daemonQuery = vi.fn(async () => ({}));
      const { deps } = ensureDeps(daemonQuery);
      const res = await handle(ensureReq({ caller }), deps);
      expect(res.status).toBe(caller ? 403 : 401);
      expect(daemonQuery).not.toHaveBeenCalled();
    }
    for (const body of [undefined, {}, { fingerprint: { path: "/x" } }, { fingerprint: FINGERPRINT, extra: 1 }]) {
      const daemonQuery = vi.fn(async () => ({}));
      const { deps } = ensureDeps(daemonQuery);
      const res = await handle(ensureReq({ body }), deps);
      expect(res.status, JSON.stringify(body)).toBe(400);
      expect(daemonQuery).not.toHaveBeenCalled();
    }
  });

  it("after revoke and restore, re-registers the identity's existing daemon session, not a second one", async () => {
    // Found on the real binary: a fresh client key collides with the still-registered session
    // ("name already bound"). Registration is idempotent on the client key, so reuse it.
    const daemonQuery = vi.fn(async (method: string) =>
      method === "local.system.ensure"
        ? { agentId: "a_1", name: "backup-job", credential: DAEMON_SECRET }
        : { agentId: "a_1", name: "backup-job", state: "revoked", revokedCredentials: 1 });
    const { deps, submit } = ensureDeps(daemonQuery);
    const first = (await handle(ensureReq(), deps)).body as { token: string };
    await handle(req({ method: "POST", path: "/api/v1/system-identities/backup-job/revoke" }), deps);
    const res = await handle(ensureReq(), deps);
    expect(res.status).toBe(201);
    expect(submit).toHaveBeenCalledTimes(2);
    const keys = submit.mock.calls.map((call) => (call as unknown as [string, { clientKey: string }])[1].clientKey);
    expect(keys[1]).toBe(keys[0]);
    const token = (res.body as { token: string }).token;
    expect(token).not.toBe(first.token);
    expect(await currentScript(first.token, { db: credentialDb, now: Date.now })).toBeNull();
    expect(await currentScript(token, { db: credentialDb, now: Date.now })).not.toBeNull();
  });

  it("revoke also revokes the identity's script credentials", async () => {
    const daemonQuery = vi.fn(async (method: string) =>
      method === "local.system.ensure"
        ? { agentId: "a_1", name: "backup-job", credential: DAEMON_SECRET }
        : { agentId: "a_1", name: "backup-job", state: "revoked", revokedCredentials: 1 });
    const { deps } = ensureDeps(daemonQuery);
    const token = ((await handle(ensureReq(), deps)).body as { token: string }).token;
    const res = await handle(
      req({ method: "POST", path: "/api/v1/system-identities/backup-job/revoke" }),
      deps,
    );
    expect(res.status).toBe(200);
    expect(await currentScript(token, { db: credentialDb, now: Date.now })).toBeNull();
  });

  it("is listed in the capability projection", () => {
    expect(restCapabilityRoutes().some(
      (r) => r.method === "POST" && r.path === "/api/v1/system-identities/{name}/ensure",
    )).toBe(true);
  });
});
