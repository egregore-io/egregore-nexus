// @vitest-environment node
import { mkdtemp, mkdir, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";

import { handle } from "@server/api/router";
import type { ApiDeps, ApiRequest, ApiResponse, GatewayCallerIdentity } from "@server/api/http";
import { Kind, Locality, Tier } from "@shared/types";
import { createMcpHubClient, hubIdentityFor, MCP_HUB_POLL_TIMEOUT_MS, principalOwnerKey, type McpHubClient } from "./hubClient";
import { createMcpHubDiscovery, resolveHubIpcEndpoint } from "./hubDiscovery";
import { FAKE_ADMIN_TOKEN, FakeMcpHub } from "./test-fixtures/fakeMcpHub";
import { createMemoryMcpAclStore, DEFAULT_MCP_ACL } from "./acl";

// These tests cover proxy mechanics and per-provider ownership. Under the seeded default ACL
// only operators may provide, so local agents get an explicit provide grant here; ACL
// enforcement itself is covered in acl.test.ts.
const AGENTS_MAY_PROVIDE = {
  ...DEFAULT_MCP_ACL,
  entries: [
    ...DEFAULT_MCP_ACL.entries,
    { subject: "group:@local-agents", resource: "*", actions: ["provide" as const] },
  ],
};

const ALICE: GatewayCallerIdentity = {
  id: "bearer:bt_alice", name: "alice", project: "default", kind: Kind.Agent,
  tier: Tier.Agent, scopes: ["message:send", "mcp:call", "mcp:provide"], agentId: "a_alice", sessionId: "s_alice",
};
const PEER_CALLER: GatewayCallerIdentity = {
  id: "bearer:bt_bravo", name: "bravo", project: "default", kind: Kind.Agent,
  tier: Tier.Agent, scopes: ["message:send", "mcp:call", "mcp:provide"], agentId: "a_bravo", sessionId: "s_bravo",
};
const OPERATOR: GatewayCallerIdentity = {
  id: "bearer:bt_op", name: "operator", project: "default", kind: Kind.Human,
  tier: Tier.Admin, scopes: ["admin:*"], sessionId: "s_op",
};

const SECRET_PATTERN = /nxmcp_|nxprov_|fake-admin-secret/;

function setup(hub = new FakeMcpHub()) {
  const client = createMcpHubClient({
    resolveEndpoint: async () => hub.endpoint(),
    fetch: hub.fetch as typeof fetch,
    ipcCall: hub.ipcCall,
  });
  const bodies: unknown[] = [];
  const deps: ApiDeps = {
    db: async () => { throw new Error("read DB must not be reached"); },
    mcpHub: client,
    mcpAcl: createMemoryMcpAclStore({ initial: AGENTS_MAY_PROVIDE }),
  };
  async function send(
    method: string,
    path: string,
    caller: GatewayCallerIdentity | undefined,
    body?: unknown,
    query: Record<string, string> = {},
    overrideDeps: ApiDeps = deps,
  ): Promise<ApiResponse> {
    const req: ApiRequest = { method, path: `/api/v1${path}`, query, headers: {}, caller, body };
    const res = await handle(req, overrideDeps);
    bodies.push(res.body);
    return res;
  }
  return { hub, client, deps, send, bodies };
}

const REGISTER = {
  providerId: "demo",
  displayName: "Demo",
  tools: [{ id: "echo", description: "Echo", inputSchema: { type: "object" } }],
};

afterEach(() => {
  vi.useRealTimers();
});

describe("/api/v1/mcp/providers proxy", () => {
  it("registers with the hub admin token, strips providerToken and binds the provider to the caller", async () => {
    const t = setup();
    const res = await t.send("POST", "/mcp/providers", ALICE, REGISTER);
    expect(res.status).toBe(200);
    expect(res.body).toMatchObject({ providerId: "demo", registrationId: expect.any(String), toolCount: 1 });
    expect(res.body).not.toHaveProperty("providerToken");
    expect(JSON.stringify(res.body)).not.toMatch(SECRET_PATTERN);

    const register = t.hub.calls.find((c) => c.path === "/providers/register")!;
    expect(register.bearer).toBe(FAKE_ADMIN_TOKEN);
    expect(register.body).toMatchObject({ providerId: "demo", invoke: { transport: "pull" } });

    // Owner calls use the provider token kept server-side, never the admin token.
    const hb = await t.send("POST", "/mcp/providers/demo/heartbeat", ALICE, { leaseTtlSec: 30 });
    expect(hb.status).toBe(200);
    const hubHb = t.hub.calls.find((c) => c.path === "/providers/demo/heartbeat")!;
    expect(hubHb.bearer).toBe(t.hub.providers.get("demo")!.token);
  });

  it("rejects malformed provider ids and non-pull invoke transports before reaching the hub", async () => {
    const t = setup();
    expect((await t.send("POST", "/mcp/providers", ALICE, { ...REGISTER, providerId: "Bad-Id" })).status).toBe(400);
    const callback = await t.send("POST", "/mcp/providers", ALICE, {
      ...REGISTER, invoke: { transport: "http_callback", url: "http://127.0.0.1:9/x" },
    });
    expect(callback.status).toBe(400);
    expect(t.hub.calls).toHaveLength(0);
  });

  it("answers 403 to a non-owner for heartbeat, catalog, poll, result and delete; a local operator may act", async () => {
    const t = setup();
    await t.send("POST", "/mcp/providers", ALICE, REGISTER);
    const before = t.hub.calls.length;

    const attempts: Array<[string, string, unknown?]> = [
      ["POST", "/mcp/providers/demo/heartbeat", {}],
      ["PUT", "/mcp/providers/demo/catalog", { tools: [] }],
      ["POST", "/mcp/providers/demo/invocations/poll", {}],
      ["POST", "/mcp/providers/demo/invocations/req_1/result", { content: [] }],
      ["DELETE", "/mcp/providers/demo"],
    ];
    for (const [method, path, body] of attempts) {
      const res = await t.send(method, path, PEER_CALLER, body);
      expect({ method, path, status: res.status }).toEqual({ method, path, status: 403 });
    }
    expect(t.hub.calls.length).toBe(before);

    const adminHb = await t.send("POST", "/mcp/providers/demo/heartbeat", OPERATOR, {});
    expect(adminHb.status).toBe(200);
  });

  it("an Admin-tier agent with provide manages only its own provider, never another principal's", async () => {
    const t = setup();
    const ADMIN_AGENT: GatewayCallerIdentity = {
      id: "bearer:bt_boss", name: "boss", project: "default", kind: Kind.Agent,
      tier: Tier.Admin, scopes: ["message:send", "mcp:call", "mcp:provide", "admin:*"], agentId: "a_boss", sessionId: "s_boss",
    };
    await t.send("POST", "/mcp/providers", ALICE, REGISTER);
    const before = t.hub.calls.length;
    // Cannot take over Alice's live id, nor act on her provider.
    const takeover = await t.send("POST", "/mcp/providers", ADMIN_AGENT, REGISTER);
    expect(takeover.status).toBe(409);
    for (const [method, path, body] of [
      ["POST", "/mcp/providers/demo/heartbeat", {}],
      ["PUT", "/mcp/providers/demo/catalog", { tools: [] }],
      ["POST", "/mcp/providers/demo/invocations/poll", {}],
      ["POST", "/mcp/providers/demo/invocations/req_1/result", { content: [] }],
      ["DELETE", "/mcp/providers/demo"],
    ] as Array<[string, string, unknown?]>) {
      const res = await t.send(method, path, ADMIN_AGENT, body);
      expect({ method, path, status: res.status }).toEqual({ method, path, status: 403 });
    }
    // Only the hub's GET /providers liveness check ran for the refused takeover; no register.
    expect(t.hub.calls.slice(before).some((c) => c.path === "/providers/register")).toBe(false);
    // Its own provider is fully manageable.
    const own = await t.send("POST", "/mcp/providers", ADMIN_AGENT, { ...REGISTER, providerId: "bossprov" });
    expect(own.status).toBe(200);
    expect((await t.send("POST", "/mcp/providers/bossprov/heartbeat", ADMIN_AGENT, {})).status).toBe(200);
    expect((await t.send("DELETE", "/mcp/providers/bossprov", ADMIN_AGENT)).status).toBe(204);
    // A local human operator may still act on Alice's provider.
    expect((await t.send("POST", "/mcp/providers/demo/heartbeat", OPERATOR, {})).status).toBe(200);
  });

  it("refuses a non-owner registration that would replace a live provider, without calling register", async () => {
    const t = setup();
    await t.send("POST", "/mcp/providers", ALICE, REGISTER);
    const res = await t.send("POST", "/mcp/providers", PEER_CALLER, REGISTER);
    expect(res.status).toBe(409);
    expect(t.hub.calls.filter((c) => c.path === "/providers/register")).toHaveLength(1);

    // The owner may re-register (new registration replaces the old one).
    const again = await t.send("POST", "/mcp/providers", ALICE, REGISTER);
    expect(again.status).toBe(200);
  });

  it("passes poll 204 through as 204 and 200 payloads through unchanged; result forwards to the hub", async () => {
    const t = setup();
    await t.send("POST", "/mcp/providers", ALICE, REGISTER);

    const idle = await t.send("POST", "/mcp/providers/demo/invocations/poll", ALICE, { waitMs: 10 });
    expect(idle).toEqual({ status: 204, body: null });

    const payload = {
      requestId: "req_1", providerId: "demo", registrationId: "reg_x", toolId: "echo",
      arguments: { x: 1 }, caller: { agentId: "a_carol" }, timeoutMs: 15_000, deadlineAtMs: 5,
    };
    t.hub.enqueue("demo", payload);
    const work = await t.send("POST", "/mcp/providers/demo/invocations/poll", ALICE, {}, { waitMs: "1000" });
    expect(work).toEqual({ status: 200, body: payload });
    expect(t.hub.calls.at(-1)!.path).toBe("/providers/demo/invocations/poll?waitMs=1000");

    const result = await t.send("POST", "/mcp/providers/demo/invocations/req_1/result", ALICE, {
      content: [{ type: "text", text: "ok" }], isError: false,
    });
    expect(result).toEqual({ status: 200, body: { ok: true, requestId: "req_1" } });
    expect(t.hub.providers.get("demo")!.results.get("req_1")).toMatchObject({ isError: false });

    const unknown = await t.send("POST", "/mcp/providers/demo/invocations/req_unknown/result", ALICE, { content: [] });
    expect(unknown.status).toBe(404);
  });

  it("gives the poll leg a budget above the hub's 30 s wait (aborts only after 35 s → 504)", async () => {
    vi.useFakeTimers();
    const t = setup();
    await t.send("POST", "/mcp/providers", ALICE, REGISTER);
    let signal: AbortSignal | undefined;
    t.hub.pollGate = (s) => {
      signal = s;
      return new Promise<void>((resolve, reject) => {
        s?.addEventListener("abort", () => reject(new Error("aborted")));
        setTimeout(resolve, 31_000);
      });
    };
    const slow = t.send("POST", "/mcp/providers/demo/invocations/poll", ALICE, { waitMs: 30_000 });
    await vi.advanceTimersByTimeAsync(31_000);
    expect(signal?.aborted).toBe(false);
    expect((await slow).status).toBe(204);

    t.hub.pollGate = (s) => new Promise<void>((_, reject) => {
      s?.addEventListener("abort", () => reject(new Error("aborted")));
    });
    const stuck = t.send("POST", "/mcp/providers/demo/invocations/poll", ALICE, {});
    await vi.advanceTimersByTimeAsync(MCP_HUB_POLL_TIMEOUT_MS - 1);
    let settled = false;
    void stuck.then(() => { settled = true; });
    await vi.advanceTimersByTimeAsync(0);
    expect(settled).toBe(false);
    await vi.advanceTimersByTimeAsync(2);
    const timedOut = await stuck;
    expect(timedOut.status).toBe(504);
    expect(MCP_HUB_POLL_TIMEOUT_MS).toBeGreaterThanOrEqual(35_000);
  });

  it("deletes with 204 and forgets the binding", async () => {
    const t = setup();
    await t.send("POST", "/mcp/providers", ALICE, REGISTER);
    const del = await t.send("DELETE", "/mcp/providers/demo", ALICE, undefined, { registrationId: t.hub.providers.get("demo")!.registrationId });
    expect(del).toEqual({ status: 204, body: null });
    expect(t.hub.providers.has("demo")).toBe(false);
    expect((await t.send("POST", "/mcp/providers/demo/heartbeat", ALICE, {})).status).toBe(404);
  });

  it("answers 410 and drops the binding when the hub no longer knows the registration", async () => {
    const t = setup();
    await t.send("POST", "/mcp/providers", ALICE, REGISTER);
    t.hub.forgetProviders();
    const gone = await t.send("POST", "/mcp/providers/demo/heartbeat", ALICE, {});
    expect(gone.status).toBe(410);
    expect(gone.body).toMatchObject({ error: { code: "provider_gone" } });
    expect((await t.send("POST", "/mcp/providers/demo/heartbeat", ALICE, {})).status).toBe(404);
  });

  it("answers 503 when the hub is unreachable, unconfigured, or not wired", async () => {
    const t = setup();
    t.hub.down = true;
    const down = await t.send("POST", "/mcp/providers", ALICE, REGISTER);
    expect(down.status).toBe(503);
    expect(down.body).toMatchObject({ error: { code: "mcp_hub_unavailable" } });

    const unconfigured = createMcpHubClient({ resolveEndpoint: async () => null, fetch: t.hub.fetch as typeof fetch });
    const res = await t.send("POST", "/mcp/providers", ALICE, REGISTER, {}, { ...t.deps, mcpHub: unconfigured });
    expect(res.status).toBe(503);

    const unwired = await t.send("POST", "/mcp/providers", ALICE, REGISTER, {}, { ...t.deps, mcpHub: undefined });
    expect(unwired.status).toBe(503);
  });

  it("requires a Principal", async () => {
    const t = setup();
    expect((await t.send("POST", "/mcp/providers", undefined, REGISTER)).status).toBe(401);
    expect(t.hub.calls).toHaveLength(0);
  });

  it("never returns hub, provider or admin tokens in any response body", async () => {
    const t = setup();
    await t.send("POST", "/mcp/providers", ALICE, REGISTER);
    await t.send("POST", "/mcp/providers/demo/heartbeat", ALICE, {});
    await t.send("PUT", "/mcp/providers/demo/catalog", ALICE, { tools: REGISTER.tools });
    await t.send("POST", "/mcp/providers/demo/invocations/poll", ALICE, {});
    await t.send("POST", "/mcp/providers/demo/heartbeat", PEER_CALLER, {});
    await t.send("POST", "/mcp/providers", PEER_CALLER, REGISTER);
    await t.client.listTools(ALICE);
    t.hub.forgetProviders();
    await t.send("POST", "/mcp/providers/demo/heartbeat", ALICE, {});
    for (const body of t.bodies) expect(JSON.stringify(body)).not.toMatch(SECRET_PATTERN);
  });
});

describe("per-Principal hub tokens", () => {
  it("mints one hub token per Principal, reuses it, and re-mints after a hub 401", async () => {
    const hub = new FakeMcpHub();
    const client: McpHubClient = createMcpHubClient({ resolveEndpoint: async () => hub.endpoint(), fetch: hub.fetch as typeof fetch });

    await Promise.all([client.listTools(ALICE), client.listTools(ALICE)]);
    await client.listTools(ALICE);
    expect(hub.issued).toHaveLength(1);
    expect(hub.issued[0]!.identity).toMatchObject({
      agentId: "a_alice", sessionId: "s_alice", name: "alice", project: "default", role: "agent",
    });
    const issue = hub.calls.find((c) => c.path === "/tokens/issue")!;
    expect(issue.bearer).toBe(FAKE_ADMIN_TOKEN);

    await client.listTools(PEER_CALLER);
    expect(hub.issued).toHaveLength(2);

    hub.revokeAllCallerTokens();
    const tools = await client.listTools(ALICE);
    expect(tools.length).toBeGreaterThan(0);
    expect(hub.issued).toHaveLength(3);
    const mcpCalls = hub.calls.filter((c) => c.path === "/mcp");
    expect(mcpCalls.at(-1)!.bearer).toBe(hub.issued[2]!.token);
  });
});

describe("hub discovery seam", () => {
  let dir: string | undefined;
  afterEach(async () => {
    if (dir) await rm(dir, { recursive: true, force: true });
    dir = undefined;
  });

  it("discovers hub.json via enabled mcp.hub plugin stateDir in plugins/registry.json; refuses non-loopback URLs", async () => {
    dir = await mkdtemp(join(tmpdir(), "gw-hub-discovery-"));
    await mkdir(join(dir, "mcp-hub"));
    await writeFile(join(dir, "mcp-hub", "admin.token"), "tok-value\n");
    await writeFile(join(dir, "mcp-hub", "hub.json"), JSON.stringify({
      ready: true, adminBaseUrl: "http://127.0.0.1:4102", adminTokenPath: "admin.token", mcpUrl: "http://127.0.0.1:4102/mcp",
    }));
    const resolve = createMcpHubDiscovery({ env: {}, nexusHome: dir });
    // Without an enabled mcp.hub plugin in registry.json, discovery fails closed (null).
    expect(await resolve()).toBeNull();

    await mkdir(join(dir, "plugins"), { recursive: true });
    await writeFile(join(dir, "plugins", "registry.json"), JSON.stringify({
      schemaVersion: 1,
      plugins: {
        "mcp-hub": {
          id: "mcp-hub",
          state: "enabled",
          stateDir: "mcp-hub",
          installDir: join(dir, "plugins", "mcp-hub"),
          manifest: {
            schemaVersion: 2,
            id: "mcp-hub",
            package: "@egregore/nexus-mcp-hub",
            version: "0.3.0",
            binary: "bin/nexus-mcp-hub",
            stateDir: "mcp-hub",
            capabilities: ["mcp.hub"],
          },
        },
      },
    }));
    expect(await resolve()).toEqual({ baseUrl: "http://127.0.0.1:4102", adminToken: "tok-value" });

    // Null stateDir must fail closed (never fall back to plugin id).
    await writeFile(join(dir, "plugins", "registry.json"), JSON.stringify({
      schemaVersion: 1,
      plugins: {
        "mcp-hub": {
          id: "mcp-hub",
          state: "enabled",
          stateDir: null,
          installDir: join(dir, "plugins", "mcp-hub"),
          manifest: {
            schemaVersion: 2,
            id: "mcp-hub",
            package: "@egregore/nexus-mcp-hub",
            version: "0.3.0",
            binary: "bin/nexus-mcp-hub",
            stateDir: null,
            capabilities: ["mcp.hub"],
          },
        },
      },
    }));
    expect(await resolve()).toBeNull();

    // Restore valid stateDir and verify non-loopback URL refusal.
    await writeFile(join(dir, "plugins", "registry.json"), JSON.stringify({
      schemaVersion: 1,
      plugins: {
        "mcp-hub": {
          id: "mcp-hub",
          state: "enabled",
          stateDir: "mcp-hub",
          installDir: join(dir, "plugins", "mcp-hub"),
          manifest: {
            schemaVersion: 2,
            id: "mcp-hub",
            package: "@egregore/nexus-mcp-hub",
            version: "0.3.0",
            binary: "bin/nexus-mcp-hub",
            stateDir: "mcp-hub",
            capabilities: ["mcp.hub"],
          },
        },
      },
    }));

    await writeFile(join(dir, "mcp-hub", "hub.json"), JSON.stringify({
      ready: true, adminBaseUrl: "http://example.com:4102", adminTokenPath: "admin.token",
    }));
    expect(await resolve()).toBeNull();

    expect(await createMcpHubDiscovery({ env: {}, nexusHome: join(dir, "missing") })()).toBeNull();
  });

  it("prefers the NEXUS_MCP_HUB_URL + NEXUS_MCP_HUB_ADMIN_TOKEN_FILE override", async () => {
    dir = await mkdtemp(join(tmpdir(), "gw-hub-discovery-"));
    await writeFile(join(dir, "admin.token"), "override-tok");
    const resolve = createMcpHubDiscovery({
      env: { NEXUS_MCP_HUB_URL: "http://localhost:5555/mcp", NEXUS_MCP_HUB_ADMIN_TOKEN_FILE: join(dir, "admin.token") },
      nexusHome: join(dir, "unused"),
    });
    expect(await resolve()).toEqual({ baseUrl: "http://localhost:5555", adminToken: "override-tok" });
  });

  it("validates hub.json ipcSocket paths on Unix and local named pipes on win32", () => {
    const validPipe = "\\\\.\\pipe\\nexus-mcp-hub-ipc-0123456789abcdef";
    expect(resolveHubIpcEndpoint("/tmp/state", validPipe, "win32")).toBe(validPipe);
    expect(resolveHubIpcEndpoint("/tmp/state", validPipe, "linux")).toBeUndefined();
    expect(resolveHubIpcEndpoint("/tmp/state", "\\\\remote\\pipe\\nexus-mcp-hub-ipc-0123456789abcdef", "win32")).toBeUndefined();
    expect(resolveHubIpcEndpoint("/tmp/state", "\\\\.\\pipe\\arbitrary", "win32")).toBeUndefined();
    expect(resolveHubIpcEndpoint("/tmp/state", "hub.sock", "linux")).toBe("/tmp/state/hub.sock");
    expect(resolveHubIpcEndpoint("/tmp/state", "../escape.sock", "linux")).toBeUndefined();
  });
});

describe("owner and hub identity keep local and remote Principals apart", () => {
  it("differ by locality and principalId even with the same kind, project and name", () => {
    const local = { ...OPERATOR, locality: Locality.Local };
    const remote = { ...OPERATOR, locality: Locality.External };
    const otherHuman = { ...OPERATOR, principalId: "p_other" };
    const keys = new Set([principalOwnerKey(local), principalOwnerKey(remote), principalOwnerKey(otherHuman)]);
    expect(keys.size).toBe(3);
    expect(hubIdentityFor(local).agentId).not.toBe(hubIdentityFor(remote).agentId);
    expect(hubIdentityFor(otherHuman).agentId).toBe("human:p_other");
    expect(hubIdentityFor(ALICE).agentId).toBe("a_alice");
  });
});
