// @vitest-environment node
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, expect, it } from "vitest";
import { createClient, type Client } from "@libsql/client";
import { initSchema } from "../conversation/store";
import { issueOperatorBearerToken } from "../identity/bearer";
import { registerHuman } from "../identity/human";
import type { CommandIntentSender } from "../api/http";
import { writeGatewayDiscovery } from "../gateway/discovery";
import { createHeadlessGatewayServer } from "../gateway/headless";
import { makeDispatch } from "../../routes/api/v1/$";
import { authorize } from "../permissions/authorize";
import {
  hasForwardedProxyHeaders,
  LOCAL_BUS_BRIDGE_SESSION_ID,
  LOCAL_CLIENT_KEY_HEADER,
  LOCAL_IPC_TOKEN_HEADER,
  resolveGatewayCaller,
  type GatewayIdentityDeps,
} from "./requestIdentity";
import { isLocalOperatorCaller } from "./webAuthMode";

const databases: Client[] = [];
const originalNexusHome = process.env.NEXUS_HOME;
afterEach(() => {
  for (const db of databases.splice(0)) db.close();
  if (originalNexusHome === undefined) delete process.env.NEXUS_HOME;
  else process.env.NEXUS_HOME = originalNexusHome;
});
const strict = { rejectInvalidExplicit: true, requireIdentity: true };
const headers = (cookie?: string, authorization?: string) => new Request("http://localhost/api/v1/agents/a/acp", {
  headers: { ...(cookie === undefined ? {} : { cookie }), ...(authorization === undefined ? {} : { authorization }) },
});
async function fixture(authMode: "local" | "remote" = "remote") {
  const db = createClient({ url: ":memory:" }); databases.push(db); await initSchema(db);
  let clock = 10_000;
  const deps: GatewayIdentityDeps = { db: async () => db, authMode, now: () => clock };
  const bearer = await issueOperatorBearerToken({ name: "scoped-reader", scopes: ["agent:read"] }, { db, now: () => clock });
  let id = 0;
  const human = await registerHuman({ name: "cookie-human", password: "disposable-password" }, {
    db, now: () => clock, genId: () => `identity_fixture_${++id}`,
    commands: { submit: async () => ({ sessionId: "s_human" }) } as unknown as CommandIntentSender,
  });
  return { db, deps, bearer, human, setClock: (time: number) => { clock = time; } };
}

it("unsigned local requests fail closed lazily without opening a database; verified daemon token resolves local operator lazily", async () => {
  let reads = 0;
  const unauth = await resolveGatewayCaller(headers(), {
    authMode: "local",
    verifyLocalOperatorToken: async (token) => token === "nx_op_valid",
    db: async () => { reads++; throw new Error("must stay lazy"); },
  }, strict);
  expect("rejection" in unauth && unauth.rejection.status).toBe(401);
  expect(reads).toBe(0);

  const authed = await resolveGatewayCaller(
    new Request("http://127.0.0.1/", { headers: { "x-nexus-operator-token": "nx_op_valid" } }),
    {
      authMode: "local",
      verifyLocalOperatorToken: async (token) => token === "nx_op_valid",
      db: async () => { reads++; throw new Error("must stay lazy"); },
    },
    strict,
  );
  expect(authed).toMatchObject({ caller: { credentialFacet: "local" } });
  expect(reads).toBe(0);
});

it.each(["local", "remote"] as const)("strict %s rejects invalid explicit identity instead of ambient fallback", async mode => {
  const f = await fixture(mode);
  for (const request of [headers("nexus_human=unknown"), headers("nexus_human="), headers("nexus_human"), headers(undefined, ""), headers(undefined, "Basic invalid"), headers(undefined, "Bearer invalid")]) {
    const result = await resolveGatewayCaller(request, f.deps, strict);
    expect("rejection" in result && result.rejection.status).toBe(401);
    expect("caller" in result).toBe(false);
  }
});

it("keeps remote anonymous reads distinct from required identity", async () => {
  const f = await fixture();
  expect(await resolveGatewayCaller(headers(), f.deps, { rejectInvalidExplicit: false, requireIdentity: false })).toEqual({ caller: undefined });
  const result = await resolveGatewayCaller(headers(), f.deps, strict);
  expect("rejection" in result && result.rejection.status).toBe(401);
});

it("preserves valid cookie precedence and invalid-cookie valid-bearer fallback", async () => {
  const f = await fixture("local");
  expect(await resolveGatewayCaller(headers(`nexus_human=${f.human.cookieToken}`, "Bearer invalid"), f.deps, strict)).toMatchObject({ caller: { name: "cookie-human", credentialFacet: "human" } });
  expect(await resolveGatewayCaller(headers("nexus_human=invalid", `Bearer ${f.bearer.accessToken}`), f.deps, strict)).toMatchObject({ caller: { name: "scoped-reader", scopes: ["agent:read"] } });
});

it("rereads bearer revocation and expiry on every invocation", async () => {
  const f = await fixture();
  const request = headers(undefined, `Bearer ${f.bearer.accessToken}`);
  expect(await resolveGatewayCaller(request, f.deps, strict)).toHaveProperty("caller");
  f.setClock(f.bearer.expiresAt);
  expect(await resolveGatewayCaller(request, f.deps, strict)).toHaveProperty("rejection");
  f.setClock(10_000);
  await f.db.execute({ sql: "UPDATE credentials SET revoked_at=1 WHERE credential_id=?", args: [f.bearer.tokenId] });
  expect(await resolveGatewayCaller(request, f.deps, strict)).toHaveProperty("rejection");
});

it("rereads removed human sessions without interpreting them as local operator", async () => {
  const f = await fixture("local");
  const request = headers(`nexus_human=${f.human.cookieToken}`);
  expect(await resolveGatewayCaller(request, f.deps, strict)).toMatchObject({ caller: { credentialFacet: "human" } });
  await f.db.execute("DELETE FROM human_session");
  expect(await resolveGatewayCaller(request, f.deps, strict)).toHaveProperty("rejection");
  // Even non-strict reads fail closed without an ambient local operator fallback.
  expect(await resolveGatewayCaller(request, f.deps, { rejectInvalidExplicit: false, requireIdentity: false })).toEqual({ caller: undefined });
});

it.each(["local", "remote"] as const)(
  "resolves verified local-IPC agent caller with narrow bus scopes in %s mode",
  async mode => {
    const f = await fixture(mode);
    const deps: GatewayIdentityDeps = {
      ...f.deps,
      verifyLocalIpcToken: async token => token === "boot-secret-1",
      resolveLocalClientKey: async key =>
        key === "ck_alpha"
          ? {
              agentId: "a_alpha",
              name: "alpha",
              project: "proj-x",
              sessionId: "s_alpha",
              kind: "agent",
              locality: "local",
              tier: "agent",
            }
          : null,
    };

    const req = new Request("http://localhost/api/v1/messages", {
      method: "POST",
      headers: {
        [LOCAL_IPC_TOKEN_HEADER]: "boot-secret-1",
        [LOCAL_CLIENT_KEY_HEADER]: "ck_alpha",
      },
    });
    const res = await resolveGatewayCaller(req, deps, {
      rejectInvalidExplicit: false,
      requireIdentity: false,
      allowLocalIpc: true,
    });
    expect("caller" in res).toBe(true);
    if (!("caller" in res)) return;
    expect(res.caller).toMatchObject({
      id: "a_alpha",
      agentId: "a_alpha",
      name: "alpha",
      project: "proj-x",
      sessionId: "s_alpha",
      runtimeId: "s_alpha",
      clientKey: "ck_alpha",
      kind: "agent",
      locality: "local",
      tier: "agent",
      credentialFacet: "machine",
    });
    expect(res.caller?.scopes).toEqual([
      "message:send",
      "message:read",
      "search:read",
      "thread:read",
    ]);
    expect(res.caller?.scopes).not.toContain("admin:*");
  },
);

it.each(["local", "remote"] as const)(
  "rejects missing/invalid local-IPC token, unregistered client key, and mixed auth in %s mode",
  async mode => {
    const f = await fixture(mode);
    const deps: GatewayIdentityDeps = {
      ...f.deps,
      verifyLocalIpcToken: async token => token === "boot-secret-1",
      resolveLocalClientKey: async key =>
        key === "ck_alpha"
          ? {
              agentId: "a_alpha",
              name: "alpha",
              project: "default",
              sessionId: "s_alpha",
              kind: "agent",
              locality: "local",
              tier: "agent",
            }
          : null,
    };

    const badRequests = [
      // Client key without IPC token must NEVER fall back to localOperatorCaller.
      new Request("http://localhost/api/v1/messages", {
        headers: { [LOCAL_CLIENT_KEY_HEADER]: "ck_alpha" },
      }),
      // Wrong IPC token with valid client key.
      new Request("http://localhost/api/v1/messages", {
        headers: {
          [LOCAL_IPC_TOKEN_HEADER]: "wrong-secret",
          [LOCAL_CLIENT_KEY_HEADER]: "ck_alpha",
        },
      }),
      // Valid IPC token with unregistered client key.
      new Request("http://localhost/api/v1/messages", {
        headers: {
          [LOCAL_IPC_TOKEN_HEADER]: "boot-secret-1",
          [LOCAL_CLIENT_KEY_HEADER]: "ck_spoof",
        },
      }),
      // Valid IPC token with empty client key header.
      new Request("http://localhost/api/v1/messages", {
        headers: {
          [LOCAL_IPC_TOKEN_HEADER]: "boot-secret-1",
          [LOCAL_CLIENT_KEY_HEADER]: "",
        },
      }),
      // Mixed bearer + local IPC headers rejected to avoid precedence ambiguity.
      new Request("http://localhost/api/v1/messages", {
        headers: {
          authorization: `Bearer ${f.bearer.accessToken}`,
          [LOCAL_IPC_TOKEN_HEADER]: "boot-secret-1",
          [LOCAL_CLIENT_KEY_HEADER]: "ck_alpha",
        },
      }),
    ];

    for (const req of badRequests) {
      const res = await resolveGatewayCaller(req, deps, {
        rejectInvalidExplicit: false,
        requireIdentity: false,
        allowLocalIpc: true,
      });
      expect("rejection" in res && res.rejection.status).toBe(401);
      expect("caller" in res).toBe(false);
    }
  },
);

it.each(["local", "remote"] as const)(
  "rejects local-IPC headers 401 when allowLocalIpc is false or omitted in %s mode",
  async mode => {
    const f = await fixture(mode);
    const deps: GatewayIdentityDeps = {
      ...f.deps,
      verifyLocalIpcToken: async token => token === "boot-secret-1",
      resolveLocalClientKey: async key =>
        key === "ck_alpha"
          ? {
              agentId: "a_alpha",
              name: "alpha",
              project: "default",
              sessionId: "s_alpha",
              kind: "agent",
              locality: "local",
              tier: "agent",
            }
          : null,
    };

    const requests = [
      new Request("http://localhost/api/v1/links", {
        headers: {
          [LOCAL_IPC_TOKEN_HEADER]: "boot-secret-1",
          [LOCAL_CLIENT_KEY_HEADER]: "ck_alpha",
        },
      }),
      new Request("http://localhost/api/v1/auth/tokens", {
        method: "POST",
        headers: {
          [LOCAL_IPC_TOKEN_HEADER]: "boot-secret-1",
        },
      }),
    ];

    for (const req of requests) {
      for (const allowLocalIpc of [undefined, false] as const) {
        const res = await resolveGatewayCaller(req, deps, {
          rejectInvalidExplicit: false,
          requireIdentity: false,
          ...(allowLocalIpc === false ? { allowLocalIpc: false } : {}),
        });
        expect("rejection" in res && res.rejection.status).toBe(401);
        expect("caller" in res).toBe(false);
      }
    }
  },
);

it.each(["local", "remote"] as const)(
  "resolves token-only local-IPC to distinct non-admin local-bus-cli principal in %s mode",
  async mode => {
    const f = await fixture(mode);
    const deps: GatewayIdentityDeps = {
      ...f.deps,
      verifyLocalIpcToken: async token => token === "boot-secret-1",
    };

    const req = new Request("http://localhost/api/v1/messages", {
      method: "POST",
      headers: {
        [LOCAL_IPC_TOKEN_HEADER]: "boot-secret-1",
      },
    });
    const res = await resolveGatewayCaller(req, deps, {
      rejectInvalidExplicit: false,
      requireIdentity: false,
      allowLocalIpc: true,
    });
    expect("caller" in res).toBe(true);
    if (!("caller" in res)) return;
    expect(res.caller).toMatchObject({
      id: LOCAL_BUS_BRIDGE_SESSION_ID,
      sessionId: LOCAL_BUS_BRIDGE_SESSION_ID,
      runtimeId: LOCAL_BUS_BRIDGE_SESSION_ID,
      kind: "human",
      locality: "local",
      tier: "agent",
      credentialFacet: "machine",
    });
    expect(res.caller?.scopes).toEqual([
      "message:send",
      "message:read",
      "search:read",
      "thread:read",
    ]);
    expect(res.caller?.scopes).not.toContain("admin:*");
    expect(isLocalOperatorCaller(res.caller)).toBe(false);
  },
);

it("enforces receiver loopback socket locality, rejects proxy headers, and rejects daemon IPC secret over HTTP", async () => {
  const f = await fixture("remote");
  const home = await mkdtemp(join(tmpdir(), "nexus-gw-local-auth-"));
  try {
    process.env.NEXUS_HOME = home;
    await writeFile(
      join(home, "daemon-ipc-endpoint.json"),
      JSON.stringify({
        version: 1,
        path: join(home, "daemon-ipc.sock"),
        token: "daemon-ipc-boot-secret-must-fail",
        daemonBootId: "boot_1",
        createdAt: 1,
      }),
      { mode: 0o600 },
    );
    const discovery = await writeGatewayDiscovery({
      home,
      port: 4199,
      authMode: "remote",
    });

    const baseDeps: GatewayIdentityDeps = {
      ...f.deps,
      resolveLocalClientKey: async key =>
        key === "ck_alpha"
          ? {
              agentId: "a_alpha",
              name: "alpha",
              project: "default",
              sessionId: "s_alpha",
              kind: "agent",
              locality: "local",
              tier: "agent",
            }
          : null,
    };

    // Daemon IPC boot secret is NEVER accepted as Gateway localBusToken.
    const daemonSecretAttempt = await resolveGatewayCaller(
      new Request("http://127.0.0.1/api/v1/messages", {
        method: "POST",
        headers: {
          [LOCAL_IPC_TOKEN_HEADER]: "daemon-ipc-boot-secret-must-fail",
          [LOCAL_CLIENT_KEY_HEADER]: "ck_alpha",
        },
      }),
      { ...baseDeps, remoteAddress: "127.0.0.1" },
      { rejectInvalidExplicit: false, requireIdentity: false, allowLocalIpc: true },
    );
    expect("rejection" in daemonSecretAttempt && daemonSecretAttempt.rejection.status).toBe(401);

    // Non-loopback peer socket, missing socket provenance (when required), non-loopback Host,
    // and forwarded proxy headers are all rejected 401 even with the real localBusToken.
    const rejectedCases: Array<{ req: Request; deps: GatewayIdentityDeps }> = [
      {
        req: new Request("http://127.0.0.1/api/v1/messages", {
          method: "POST",
          headers: {
            [LOCAL_IPC_TOKEN_HEADER]: discovery.localBusToken,
            [LOCAL_CLIENT_KEY_HEADER]: "ck_alpha",
          },
        }),
        deps: { ...baseDeps, remoteAddress: "10.0.0.5" },
      },
      {
        req: new Request("http://127.0.0.1/api/v1/messages", {
          method: "POST",
          headers: {
            [LOCAL_IPC_TOKEN_HEADER]: discovery.localBusToken,
            [LOCAL_CLIENT_KEY_HEADER]: "ck_alpha",
          },
        }),
        deps: { ...baseDeps, remoteAddress: "::ffff:192.168.1.20" },
      },
      {
        req: new Request("http://127.0.0.1/api/v1/messages", {
          method: "POST",
          headers: {
            [LOCAL_IPC_TOKEN_HEADER]: discovery.localBusToken,
            [LOCAL_CLIENT_KEY_HEADER]: "ck_alpha",
          },
        }),
        deps: { ...baseDeps, requireLocalSocket: true },
      },
      {
        req: new Request("http://10.0.0.5/api/v1/messages", {
          method: "POST",
          headers: {
            [LOCAL_IPC_TOKEN_HEADER]: discovery.localBusToken,
            [LOCAL_CLIENT_KEY_HEADER]: "ck_alpha",
          },
        }),
        deps: { ...baseDeps, remoteAddress: "127.0.0.1" },
      },
      ...[
        "x-forwarded-for",
        "forwarded",
        "x-real-ip",
        "x-forwarded-host",
        "x-forwarded-proto",
        "via",
      ].map((headerName) => ({
        req: new Request("http://127.0.0.1/api/v1/messages", {
          method: "POST",
          headers: {
            [LOCAL_IPC_TOKEN_HEADER]: discovery.localBusToken,
            [LOCAL_CLIENT_KEY_HEADER]: "ck_alpha",
            [headerName]: "127.0.0.1",
          },
        }),
        deps: { ...baseDeps, remoteAddress: "127.0.0.1" },
      })),
    ];

    for (const entry of rejectedCases) {
      const res = await resolveGatewayCaller(entry.req, entry.deps, {
        rejectInvalidExplicit: false,
        requireIdentity: false,
        allowLocalIpc: true,
      });
      expect("rejection" in res && res.rejection.status).toBe(401);
      expect("caller" in res).toBe(false);
    }

    // End-to-end headless HTTP server verifies real TCP socket provenance into makeDispatch.
    const dispatch = makeDispatch({
      db: async () => f.db,
      authMode: "remote",
      requireLocalSocket: true,
      resolveLocalClientKey: baseDeps.resolveLocalClientKey,
      messagePost: {
        send: async () => ({ messageId: "m_socket_ok", fanout: 1 }),
      },
    });
    const unavailable = async () => new Response("not found", { status: 404 });
    const server = await createHeadlessGatewayServer(
      {
        apiV1: dispatch,
        aguiObserve: unavailable,
        networkMcp: unavailable,
        webuiApi: unavailable,
      },
      {
        async startHooks() { return undefined; },
        async startProjection() {},
        async stopHooks() {},
        async stopProjection() {},
      },
    );
    try {
      await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
      const { port } = server.address() as AddressInfo;

      const directOk = await fetch(`http://127.0.0.1:${port}/api/v1/messages`, {
        method: "POST",
        headers: {
          "content-type": "application/json",
          [LOCAL_IPC_TOKEN_HEADER]: discovery.localBusToken,
          [LOCAL_CLIENT_KEY_HEADER]: "ck_alpha",
        },
        body: JSON.stringify({ to: { verb: "dm", name: "bravo" }, body: "loopback ok" }),
      });
      expect(directOk.status).toBe(201);

      const proxiedDenied = await fetch(`http://127.0.0.1:${port}/api/v1/messages`, {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "x-forwarded-for": "127.0.0.1",
          [LOCAL_IPC_TOKEN_HEADER]: discovery.localBusToken,
          [LOCAL_CLIENT_KEY_HEADER]: "ck_alpha",
        },
        body: JSON.stringify({ to: { verb: "dm", name: "bravo" }, body: "proxied denied" }),
      });
      expect(proxiedDenied.status).toBe(401);
    } finally {
      await server.shutdown();
    }
  } finally {
    await rm(home, { recursive: true, force: true });
  }
});

it("detects arbitrary x-forwarded-* proxy headers in addition to standard forwarding headers", () => {
  expect(hasForwardedProxyHeaders(new Headers({ "x-forwarded-port": "443" }))).toBe(true);
  expect(hasForwardedProxyHeaders({ "X-Forwarded-Server": "traefik" })).toBe(true);
  expect(hasForwardedProxyHeaders(new Headers({ host: "127.0.0.1:4100" }))).toBe(false);
});

// Owner 12-10: a system identity (an SDK script) has its own tier. The Gateway must carry it as
// `system`, never downgrade it to `agent`: the daemon checks the forwarded tier against the
// registered session and refuses a mismatch.
it("resolves a local-IPC system identity caller with tier system", async () => {
  const f = await fixture("local");
  const deps: GatewayIdentityDeps = {
    ...f.deps,
    verifyLocalIpcToken: async token => token === "boot-secret-1",
    resolveLocalClientKey: async key =>
      key === "ck_reminder"
        ? {
            agentId: "a_reminder",
            name: "daily-reminder",
            project: "default",
            sessionId: "s_reminder",
            kind: "app",
            locality: "local",
            tier: "system",
          }
        : null,
  };
  const req = new Request("http://localhost/api/v1/messages", {
    method: "POST",
    headers: {
      [LOCAL_IPC_TOKEN_HEADER]: "boot-secret-1",
      [LOCAL_CLIENT_KEY_HEADER]: "ck_reminder",
    },
  });
  const res = await resolveGatewayCaller(req, deps, {
    rejectInvalidExplicit: false,
    requireIdentity: false,
    allowLocalIpc: true,
  });
  expect("caller" in res).toBe(true);
  if (!("caller" in res)) return;
  expect(res.caller).toMatchObject({ agentId: "a_reminder", kind: "app", tier: "system" });
  // List A (Owner 12-10): observe and control agents, manage threads; never admin.
  for (const scope of ["message:send", "message:read", "thread:read", "thread:write", "agent:read", "agent:configure"]) {
    expect(res.caller?.scopes).toContain(scope);
  }
  expect(res.caller?.scopes).not.toContain("admin:*");
  expect(res.caller?.scopes).not.toContain("agent:lifecycle");
  expect(res.caller?.scopes).not.toContain("agent:launch");
});

it("honors daemon-resolved scopes for restricted and privileged agents and strips admin:* for non-humans", async () => {
  const f = await fixture("local");
  const deps: GatewayIdentityDeps = {
    ...f.deps,
    verifyLocalIpcToken: async token => token === "boot-secret-1",
    resolveLocalClientKey: async key => {
      if (key === "ck_restricted") {
        return {
          agentId: "agt_01JFX9K2M4N6P8Q0R2S4T6V8W0",
          name: "restricted-agent",
          project: "default",
          sessionId: "s_restricted",
          kind: "agent",
          locality: "local",
          tier: "agent",
          identityTier: "restricted",
          tierVersion: 2,
          keyId: "key_2",
          scopes: ["agent:read", "message:read", "search:read"],
        };
      }
      if (key === "ck_privileged") {
        return {
          agentId: "agt_01JFX9K2M4N6P8Q0R2S4T6V8W1",
          name: "priv-agent",
          project: "default",
          sessionId: "s_priv",
          kind: "agent",
          locality: "local",
          tier: "admin",
          identityTier: "privileged",
          tierVersion: 1,
          keyId: "key_1",
          scopes: [
            "agent:read",
            "agent:launch",
            "agent:lifecycle",
            "message:send",
            "message:read",
            "admin:*",
            "not:a:scope",
          ],
        };
      }
      return null;
    },
  };

  const restrictedRes = await resolveGatewayCaller(
    new Request("http://localhost/api/v1/messages", {
      method: "POST",
      headers: {
        [LOCAL_IPC_TOKEN_HEADER]: "boot-secret-1",
        [LOCAL_CLIENT_KEY_HEADER]: "ck_restricted",
      },
    }),
    deps,
    { rejectInvalidExplicit: false, requireIdentity: false, allowLocalIpc: true },
  );
  expect("caller" in restrictedRes).toBe(true);
  if (!("caller" in restrictedRes)) return;
  expect(restrictedRes.caller?.scopes).toEqual(["agent:read", "message:read", "search:read"]);
  expect(authorize(restrictedRes.caller, "message.send")).toMatchObject({
    allow: false,
    status: 403,
    reason: "scope",
  });
  expect(authorize(restrictedRes.caller, "message.read").allow).toBe(true);
  expect(authorize(restrictedRes.caller, "search.read").allow).toBe(true);
  expect(authorize(restrictedRes.caller, "agent.read").allow).toBe(true);

  const privRes = await resolveGatewayCaller(
    new Request("http://localhost/api/v1/agents", {
      method: "POST",
      headers: {
        [LOCAL_IPC_TOKEN_HEADER]: "boot-secret-1",
        [LOCAL_CLIENT_KEY_HEADER]: "ck_privileged",
      },
    }),
    deps,
    { rejectInvalidExplicit: false, requireIdentity: false, allowLocalIpc: true },
  );
  expect("caller" in privRes).toBe(true);
  if (!("caller" in privRes)) return;
  expect(privRes.caller?.scopes).not.toContain("admin:*");
  expect(privRes.caller?.scopes).not.toContain("not:a:scope");
  expect(authorize(privRes.caller, "agent.launch").allow).toBe(true);
  expect(authorize(privRes.caller, "agent.lifecycle").allow).toBe(true);
  expect(authorize(privRes.caller, "mcp.policy")).toMatchObject({
    allow: false,
    status: 403,
    reason: "scope",
  });
});
