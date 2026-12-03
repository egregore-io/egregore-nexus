// @vitest-environment node
// Path canonicalisation for EVERY registered /api/v1 route.
// Edge identity, route policy and route resolution must agree on one canonical path. A path with
// an empty interior segment ("//", "///", or an empty parameter) has no canonical form: it is
// refused with 404 before identity, policy or dispatch, and is never an alias of a route with a
// stronger policy. Other spellings (encoded slash, dot segments, trailing slash, letter case)
// must either resolve to the canonical route under the canonical policy or not route at all.
// Hermetic: real makeDispatch over an in-memory store with fake command/read seams; no daemon
// IPC, no vendor CLI.
import { describe, expect, it, vi } from "vitest";
import { createClient, type Client } from "@libsql/client";
import { initSchema } from "@server/conversation/store";
import { migrateGatewayStore } from "@server/store/migrations";
import { issueBearerToken } from "@server/identity/bearer";
import { handle, restCapabilityRoutes } from "@server/api/router";
import { canonicalApiPath } from "@server/api/canonicalPath";
import type { CommandIntentSender, MessagePostSender } from "@server/api/http";
import { Kind, Tier } from "@shared/types";
import { makeDispatch } from "./$";

async function fixture() {
  const db: Client = createClient({ url: ":memory:" });
  await initSchema(db);
  await migrateGatewayStore(db);
  const submit = vi.fn(async () => ({}));
  const post = vi.fn(async () => ({}));
  const readDb = vi.fn(async () => { throw new Error("hermetic fixture: read DB must not be reached"); });
  const dispatch = makeDispatch({
    db: async () => db,
    canonicalDb: () => db,
    readDb: readDb as never,
    authMode: "remote",
    commands: { submit } as unknown as CommandIntentSender,
    messagePost: { send: post } as unknown as MessagePostSender,
    humanReads: { mark: vi.fn(async () => {}) } as never,
  });
  const token = async (tier: Tier, scopes: string[]) => (await issueBearerToken({
    actor: {
      name: "fixture", agentId: "a_intruder", project: "default",
      kind: tier === Tier.Admin ? Kind.Human : Kind.Agent, tier, scopes, credentialFacet: "machine",
    },
    scopes,
  }, { db, now: Date.now })).accessToken;
  const send = (method: string, path: string, bearer?: string) => dispatch(new Request("http://local" + path, {
    method,
    headers: { ...(bearer ? { authorization: "Bearer " + bearer } : {}), "content-type": "application/json" },
    ...(method === "GET" || method === "HEAD" ? {} : { body: "{}" }),
  }));
  return { db, submit, post, readDb, token, send, close: () => db.close() };
}

/** A broad ordinary agent: every Agent-tier scope the edge policy hands out, and no admin. */
const AGENT_SCOPES = [
  "message:read", "message:send", "agent:read", "agent:configure", "agent:attach",
  "search:read", "runtime:register",
];

/** Concrete canonical path for a projected route pattern. */
function concrete(path: string): string {
  return path.replace(/\{[^}]+\}/g, "x");
}

/** Every empty-segment alias of a canonical /api/v1 path. */
function emptySegmentAliases(path: string): string[] {
  const prefix = "/api/v1";
  const parts = path.slice(prefix.length).split("/").slice(1);
  const out = new Set<string>();
  // An extra slash before each segment (including right after /api/v1).
  for (let i = 0; i < parts.length; i++) {
    out.add(prefix + "/" + [...parts.slice(0, i), "", ...parts.slice(i)].join("/"));
  }
  // The same with a trailing slash (a trailing slash alone is canonical).
  for (const alias of [...out]) out.add(alias + "/");
  // A tripled slash at every interior boundary.
  for (let i = 0; i < parts.length; i++) {
    out.add(prefix + "/" + [...parts.slice(0, i), "", "", ...parts.slice(i)].join("/"));
  }
  return [...out];
}
/**
 * An empty value for each interior parameter of a projected route pattern. An empty FINAL
 * parameter is only a trailing slash, i.e. the canonical form of the parent route.
 */
function emptyParameterAliases(pattern: string): string[] {
  const segments = pattern.split("/");
  return segments
    .map((segment, i) => segment.startsWith("{") && i < segments.length - 1
      ? segments.map((s, j) => j === i ? "" : s.startsWith("{") ? "x" : s).join("/")
      : null)
    .filter((path): path is string => path !== null);
}

describe("canonicalApiPath", () => {
  it.each([
    ["/api/v1/threads", "/api/v1/threads"],
    ["/api/v1/threads/", "/api/v1/threads"],
    ["/api/v1/threads///", "/api/v1/threads"],
    ["/api/v1", "/api/v1"],
    ["/", "/"],
    ["/api/v1/agents/x%2Fy/runtimes", "/api/v1/agents/x%2Fy/runtimes"],
  ])("%s -> %s", (input, expected) => {
    expect(canonicalApiPath(input)).toBe(expected);
  });
  it.each(["/api/v1//threads", "/api/v1/threads//x", "//api/v1/threads", "/api/v1/agents//runtimes", "/api/v1/a///b/"])(
    "%s has no canonical form", (input) => {
      expect(canonicalApiPath(input)).toBeNull();
    });
});

describe("every /api/v1 route refuses empty-segment aliases before identity, policy and dispatch", () => {
  it("no //, /// or empty-parameter alias of any registered route reaches a handler, a command or the read DB", async () => {
    const f = await fixture();
    try {
      const agent = await f.token(Tier.Agent, AGENT_SCOPES);
      const routes = restCapabilityRoutes();
      expect(routes.length).toBeGreaterThan(60);
      const leaks: Array<{ method: string; path: string; status: number }> = [];
      let checked = 0;
      for (const route of routes) {
        const paths = [...emptySegmentAliases(concrete(route.path)), ...emptyParameterAliases(route.path)];
        for (const path of paths) {
          checked++;
          const response = await f.send(route.method, path, agent);
          if (response.status !== 404) leaks.push({ method: route.method, path, status: response.status });
        }
      }
      expect(checked).toBeGreaterThan(routes.length * 3);
      expect(leaks).toEqual([]);
      expect(f.submit).not.toHaveBeenCalled();
      expect(f.post).not.toHaveBeenCalled();
      expect(f.readDb).not.toHaveBeenCalled();
    } finally {
      f.close();
    }
  });

  it("the alias is refused before identity: an invalid bearer still gets 404, not an identity rejection", async () => {
    const f = await fixture();
    try {
      const canonical = await f.send("POST", "/api/v1/admin/channel", "nexus_not_a_real_token");
      expect(canonical.status).not.toBe(404);
      for (const path of ["/api/v1//admin/channel", "/api/v1/admin//channel", "/api/v1///admin/channel/"]) {
        expect({ path, status: (await f.send("POST", path, "nexus_not_a_real_token")).status })
          .toEqual({ path, status: 404 });
        expect({ path, status: (await f.send("POST", path)).status }).toEqual({ path, status: 404 });
      }
    } finally {
      f.close();
    }
  });

  it("the pure router itself refuses empty interior segments (defence in depth)", async () => {
    const caller = { name: "fixture", project: "default", tier: Tier.Admin, scopes: ["admin:*"] };
    const store = createClient({ url: ":memory:" });
    const deps = { canonicalDb: () => store, db: async () => { throw new Error("hermetic fixture: read DB must not be reached"); } } as never;
    for (const path of ["/api/v1//health", "/api/v1/agents//runtimes", "/api/v1/threads//history"]) {
      const res = await handle({ method: "GET", path, query: {}, headers: {}, caller } as never, deps);
      expect({ path, status: res.status }).toEqual({ path, status: 404 });
    }
    const canonical = await handle({ method: "GET", path: "/api/v1/health/", query: {}, headers: {}, caller } as never, deps);
    expect(canonical.status).toBe(200);
    store.close();
  });
});

describe("other spellings never reach a route under a weaker policy", () => {
  // Admin-only routes, as an ordinary agent: the canonical outcome is 403.
  const ADMIN_ROUTES: Array<[string, string]> = [
    ["POST", "/api/v1/admin/channel"],
    ["POST", "/api/v1/agents/x/credentials"],
    ["DELETE", "/api/v1/agents/x/credentials/x"],
    ["POST", "/api/v1/threads/x/archive"],
    ["DELETE", "/api/v1/sources/x"],
  ];

  it("trailing slash and dot segments resolve to the canonical route under the canonical policy", async () => {
    const f = await fixture();
    try {
      const agent = await f.token(Tier.Agent, AGENT_SCOPES);
      for (const [method, path] of ADMIN_ROUTES) {
        const rest = path.slice("/api/v1/".length);
        for (const spelling of [
          path,
          path + "/",
          `/api/v1/zz/../${rest}`,
          `/api/v1/./${rest}`,
          `/api/v1/zz/%2e%2e/${rest}`,
          `/api/v1/%2E/${rest}`,
        ]) {
          expect({ method, spelling, status: (await f.send(method, spelling, agent)).status })
            .toEqual({ method, spelling, status: 403 });
        }
      }
      expect(f.submit).not.toHaveBeenCalled();
    } finally {
      f.close();
    }
  });

  it("encoded slashes and other letter cases do not route at all", async () => {
    const f = await fixture();
    try {
      const agent = await f.token(Tier.Agent, AGENT_SCOPES);
      const admin = await f.token(Tier.Admin, ["admin:*"]);
      for (const [method, path] of ADMIN_ROUTES) {
        const rest = path.slice("/api/v1/".length);
        const parts = rest.split("/");
        const spellings = [
          // Two static segments joined by an encoded slash.
          `/api/v1/${parts[0]}%2F${parts.slice(1).join("/")}`,
          `/api/v1/${parts[0]}%2f${parts.slice(1).join("/")}`,
          `/api/v1%2F${rest}`,
          // Letter case: the router and the policy are both case-sensitive.
          `/api/v1/${parts[0]!.toUpperCase()}/${parts.slice(1).join("/")}`,
          `/API/v1/${rest}`,
          `/api/V1/${rest}`,
        ];
        for (const spelling of spellings) {
          // Even an admin that passes every policy finds no route: the spelling is not an alias.
          expect({ method, spelling, status: (await f.send(method, spelling, admin)).status })
            .toEqual({ method, spelling, status: 404 });
          // An ordinary agent is refused by policy or finds no route; it never reaches a handler.
          expect([403, 404]).toContain((await f.send(method, spelling, agent)).status);
        }
      }
      expect(f.submit).not.toHaveBeenCalled();
      expect(f.readDb).not.toHaveBeenCalled();
    } finally {
      f.close();
    }
  });

  it("an encoded slash inside a parameter stays a parameter of the same route and policy", async () => {
    const f = await fixture();
    try {
      const agent = await f.token(Tier.Agent, AGENT_SCOPES);
      // Canonical admin route with a parameter that contains an encoded slash: still admin-only.
      expect((await f.send("POST", "/api/v1/agents/x%2Fcredentials/credentials", agent)).status).toBe(403);
      expect((await f.send("DELETE", "/api/v1/sources/x%2Fy", agent)).status).toBe(403);
      expect(f.submit).not.toHaveBeenCalled();
    } finally {
      f.close();
    }
  });
});

describe("positive mirrors", () => {
  it("canonical, trailing-slash and query forms keep their policy outcome", async () => {
    const f = await fixture();
    try {
      const agent = await f.token(Tier.Agent, ["message:read"]);
      for (const path of ["/api/v1/health", "/api/v1/health/", "/api/v1/health?x=1"]) {
        expect((await f.send("GET", path)).status).toBe(200);
      }
      for (const path of ["/api/v1/admin/channel", "/api/v1/admin/channel/", "/api/v1/admin/channel?x=1"]) {
        expect((await f.send("POST", path, agent)).status).toBe(403);
      }
      expect((await f.send("GET", "/api/v1/capabilities", agent)).status).toBe(200);
      expect((await f.send("GET", "/api/v1/capabilities/", agent)).status).toBe(200);
      expect(f.submit).not.toHaveBeenCalled();
    } finally {
      f.close();
    }
  });
});
