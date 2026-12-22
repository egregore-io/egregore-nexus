import { createClient, type Client } from "@libsql/client";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { initSchema } from "@server/conversation/store";
import { issueBearerToken } from "@server/identity/bearer";
import type { ApiDeps, GatewayCallerIdentity, MessagePostSender } from "@server/api/http";
import { Kind, Locality, Tier } from "@shared/types";
import { makeMcpDispatch } from "../../routes/api/mcp";
import { makeDispatch as makeApiDispatch } from "../../routes/api/v1/$";
import { createMcpHubClient } from "./hubClient";
import {
  clearLocalHubGrantCacheForTests,
  handleNetworkMcp,
  setLocalHubRetryDelaysForTests,
} from "./http";
import { postMcpProvider } from "@server/api/handlers";
import { FakeMcpHub } from "./test-fixtures/fakeMcpHub";

const ALICE: GatewayCallerIdentity = {
  id: "bearer:bt_alice", name: "alice", project: "default", kind: Kind.Agent,
  tier: Tier.Agent, scopes: ["message:send", "mcp:call", "mcp:provide"], agentId: "a_alice", sessionId: "s_alice",
};

const SECRET_PATTERN = /nxmcp_|nxprov_|fake-admin-secret/;

beforeEach(() => {
  clearLocalHubGrantCacheForTests();
  setLocalHubRetryDelaysForTests([1, 2]);
});

afterEach(() => {
  clearLocalHubGrantCacheForTests();
  setLocalHubRetryDelaysForTests(undefined);
});

function setup() {
  const hub = new FakeMcpHub();
  const mcpHub = createMcpHubClient({
    resolveEndpoint: async () => hub.endpoint(),
    fetch: hub.fetch as typeof fetch,
    ipcCall: hub.ipcCall,
  });
  const send = vi.fn(async () => ({ messageId: "m_1", fanout: 1 }));
  const deps: ApiDeps = {
    db: async () => { throw new Error("read DB must not be reached"); },
    messagePost: { send } as MessagePostSender,
    mcpHub,
  };
  return { hub, mcpHub, deps, send };
}

async function registerDemo(t: ReturnType<typeof setup>, tools = ["echo", "fail", "leak"]) {
  const res = await t.mcpHub.registerProvider(ALICE, {
    providerId: "demo",
    displayName: "Demo",
    tools: tools.map((id) => ({ id, description: id, inputSchema: { type: "object" } })),
  });
  expect(res.status).toBe(200);
}

function rpc(method: string, params?: unknown) {
  return { jsonrpc: "2.0", id: 7, method, params };
}

describe("/api/mcp with the MCP hub", () => {
  it("routes bus tools (dm/post/reply/publish) through Hub grants.check and honors Hub denials", async () => {
    const t = setup();
    t.hub.grantRules.push({ agentId: "a_alice", target: "nexus_bus/publish", effect: "deny" });

    const list = await handleNetworkMcp(rpc("tools/list"), ALICE, t.deps);
    const tools = (list.body as { result: { tools: Array<{ name: string }> } }).result.tools;
    expect(tools.map((tool) => tool.name)).toEqual(["dm", "post", "reply"]);
    expect(t.hub.ipcCalls.some((c) => c.method === "grants.check" && c.params.providerId === "nexus_bus")).toBe(true);

    const dm = await handleNetworkMcp(
      rpc("tools/call", { name: "dm", arguments: { to: "bravo", message: "hi" } }),
      ALICE,
      t.deps,
    );
    expect(dm.body).toMatchObject({ result: { isError: false } });
    expect(t.send).toHaveBeenCalledTimes(1);

    const denied = await handleNetworkMcp(
      rpc("tools/call", { name: "publish", arguments: { topic: "news", message: "blocked" } }),
      ALICE,
      t.deps,
    );
    expect(denied.body).toMatchObject({ result: { isError: true, content: [{ text: "not allowed to call publish" }] } });
    expect(t.send).toHaveBeenCalledTimes(1);
  });

  it("verifies _meta.hubForwardProof via Hub grants.verify_forward on bus tools and rejects invalid/mismatched proofs", async () => {
    const t = setup();
    t.hub.forwardProofs.set("nxfwd_good", {
      proof: "nxfwd_good",
      tool: "dm",
      caller: { agentId: "a_alice", sessionId: "s_alice", name: "alice", project: "default" },
    });
    const okCall = await handleNetworkMcp(
      rpc("tools/call", { name: "dm", arguments: { to: "bravo", message: "hi" }, _meta: { hubForwardProof: "nxfwd_good" } }),
      ALICE,
      t.deps,
    );
    expect(okCall.body).toMatchObject({ result: { isError: false } });
    expect(t.hub.ipcCalls.some((c) => c.method === "grants.verify_forward" && c.params.tool === "dm")).toBe(true);

    // Reusing single-use proof fails closed.
    const replay = await handleNetworkMcp(
      rpc("tools/call", { name: "dm", arguments: { to: "bravo", message: "hi" }, _meta: { hubForwardProof: "nxfwd_good" } }),
      ALICE,
      t.deps,
    );
    expect(replay.body).toMatchObject({ result: { isError: true } });

    // Proof minted for another agent is rejected.
    t.hub.forwardProofs.set("nxfwd_other", {
      proof: "nxfwd_other",
      tool: "post",
      caller: { agentId: "a_bravo", sessionId: "s_bravo", name: "bravo", project: "default" },
    });
    const mismatch = await handleNetworkMcp(
      rpc("tools/call", { name: "post", arguments: { thread: "t", message: "hi" }, _meta: { hubForwardProof: "nxfwd_other" } }),
      ALICE,
      t.deps,
    );
    expect(mismatch.body).toMatchObject({ result: { isError: true } });
  });

  it("retries local bus calls automatically across transient Hub restarts and preserves cached Hub denials while down", async () => {
    const t = setup();
    // 1. Transient restart (2 IPC failures then recovery): local dm succeeds via live Hub check.
    t.hub.ipcFailuresRemaining = 2;
    const recovered = await handleNetworkMcp(
      rpc("tools/call", { name: "dm", arguments: { to: "bravo", message: "after restart" } }),
      ALICE,
      t.deps,
    );
    expect(recovered.body).toMatchObject({ result: { isError: false } });
    expect(t.hub.ipcCalls.filter((c) => c.method === "grants.check")).toHaveLength(3);

    // 2. Explicit Hub deny observed while Hub is up stays denied even if Hub later goes down.
    t.hub.grantRules.push({ agentId: "a_alice", target: "nexus_bus/publish", effect: "deny" });
    const deniedOnline = await handleNetworkMcp(
      rpc("tools/call", { name: "publish", arguments: { topic: "t", message: "no" } }),
      ALICE,
      t.deps,
    );
    expect(deniedOnline.body).toMatchObject({ result: { isError: true } });

    t.hub.down = true;
    const deniedOffline = await handleNetworkMcp(
      rpc("tools/call", { name: "publish", arguments: { topic: "t", message: "still no" } }),
      ALICE,
      t.deps,
    );
    expect(deniedOffline.body).toMatchObject({ result: { isError: true } });
  });

  it("tools/list merges the Gateway bus tools with namespaced hub tools, without hub bus duplicates", async () => {
    const t = setup();
    await registerDemo(t, ["echo"]);
    const res = await handleNetworkMcp(rpc("tools/list"), ALICE, t.deps);
    const names = ((res.body as { result: { tools: Array<{ name: string }> } }).result.tools).map((x) => x.name);
    expect(names).toEqual(["dm", "post", "reply", "publish", "demo__echo"]);
    const hubCall = t.hub.calls.find((c) => c.path === "/mcp")!;
    expect(hubCall.bearer).toBe(t.hub.issued[0]!.token);
  });

  it("tools/call routes hub tool names to the hub as the caller and bus tools locally", async () => {
    const t = setup();
    await registerDemo(t);
    const hubRes = await handleNetworkMcp(rpc("tools/call", { name: "demo__echo", arguments: { x: 1 } }), ALICE, t.deps);
    expect(hubRes.status).toBe(200);
    const body = hubRes.body as { id: unknown; result: { content: Array<{ text: string }>; isError: boolean } };
    expect(body.id).toBe(7);
    expect(body.result.isError).toBe(false);
    const echoed = JSON.parse(body.result.content[0]!.text);
    expect(echoed).toMatchObject({ tool: "demo__echo", args: { x: 1 }, caller: { agentId: "a_alice", name: "alice" } });
    expect(t.send).not.toHaveBeenCalled();
    const forwarded = t.hub.calls.find((c) => c.path === "/mcp" && (c.body as { method: string }).method === "tools/call")!;
    expect((forwarded.body as { params: { _meta: { idempotencyKey: string } } }).params._meta.idempotencyKey)
      .toMatch(/^gateway:/);

    const dm = await handleNetworkMcp(rpc("tools/call", { name: "dm", arguments: { to: "bravo", message: "hi" } }), ALICE, t.deps);
    expect((dm.body as { result: { isError: boolean } }).result.isError).toBe(false);
    expect(t.send).toHaveBeenCalledTimes(1);
    expect(t.hub.calls.filter((c) => c.path === "/mcp")).toHaveLength(1);
  });

  it("passes hub JSON-RPC errors through with their codes and redacts token values", async () => {
    const t = setup();
    await registerDemo(t);
    const failed = await handleNetworkMcp(rpc("tools/call", { name: "demo__fail", arguments: {} }), ALICE, t.deps);
    expect(failed.body).toEqual({ jsonrpc: "2.0", id: 7, error: { code: -32602, message: "invalid arguments: bad input" } });

    const leak = await handleNetworkMcp(rpc("tools/call", { name: "demo__leak", arguments: {} }), ALICE, t.deps);
    expect((leak.body as { error: { code: number } }).error.code).toBe(-32000);
    expect(JSON.stringify(leak.body)).not.toMatch(SECRET_PATTERN);
  });

  it("keeps bus tools working when the hub is unreachable; hub tool calls fail with a JSON-RPC error", async () => {
    const t = setup();
    t.hub.down = true;
    const list = await handleNetworkMcp(rpc("tools/list"), ALICE, t.deps);
    const names = ((list.body as { result: { tools: Array<{ name: string }> } }).result.tools).map((x) => x.name);
    expect(names).toEqual(["dm", "post", "reply", "publish"]);

    const dm = await handleNetworkMcp(rpc("tools/call", { name: "dm", arguments: { to: "bravo", message: "hi" } }), ALICE, t.deps);
    expect((dm.body as { result: { isError: boolean } }).result.isError).toBe(false);

    const hubCall = await handleNetworkMcp(rpc("tools/call", { name: "demo__echo", arguments: {} }), ALICE, t.deps);
    expect(hubCall.body).toMatchObject({ error: { code: -32004 } });

    const unwired = await handleNetworkMcp(rpc("tools/call", { name: "demo__echo" }), ALICE, { ...t.deps, mcpHub: undefined });
    expect(unwired.body).toMatchObject({ error: { code: -32004 } });
    const unknown = await handleNetworkMcp(rpc("tools/call", { name: "nope" }), ALICE, t.deps);
    expect(unknown.body).toMatchObject({ error: { code: -32601 } });
  });
});

describe("framework routes wire the hub seam", () => {
  async function makeDb(): Promise<Client> {
    const db = createClient({ url: ":memory:" });
    await initSchema(db);
    return db;
  }

  async function agentBearer(db: Client, scopes = ["message:send", "mcp:call", "mcp:provide"]): Promise<string> {
    let seq = 0;
    const issued = await issueBearerToken(
      {
        actor: { ...ALICE, credentialFacet: "machine", scopes: [...(ALICE.scopes ?? []), ...scopes] },
        scopes,
        ttlMs: 60_000,
      },
      { db, now: () => 1_000_000, genId: () => `hub_${++seq}`, randomSecret: (p) => `${p}_secret_${++seq}` },
    );
    return issued.accessToken;
  }

  it("/api/v1/mcp/providers registers, strips the provider token and deletes with an empty 204", async () => {
    const t = setup();
    const db = await makeDb();
    const token = await agentBearer(db);
    const dispatch = makeApiDispatch({
      db: async () => db, now: () => 1_000_000, mcpHub: () => t.mcpHub,
    });
    const headers = { authorization: `Bearer ${token}`, "content-type": "application/json" };

    const reg = await dispatch(new Request("http://localhost/api/v1/mcp/providers", {
      method: "POST", headers, body: JSON.stringify({ providerId: "demo", displayName: "Demo", tools: [] }),
    }));
    expect(reg.status).toBe(200);
    const regText = await reg.text();
    expect(regText).not.toMatch(SECRET_PATTERN);
    expect(t.hub.issued).toHaveLength(0);

    const poll = await dispatch(new Request("http://localhost/api/v1/mcp/providers/demo/invocations/poll", {
      method: "POST", headers, body: JSON.stringify({ waitMs: 0 }),
    }));
    expect(poll.status).toBe(204);
    expect(await poll.text()).toBe("");

    const del = await dispatch(new Request("http://localhost/api/v1/mcp/providers/demo", { method: "DELETE", headers }));
    expect(del.status).toBe(204);
    expect(await del.text()).toBe("");

    const noHub = makeApiDispatch({
      db: async () => db, now: () => 1_000_000,
    });
    const unavailable = await noHub(new Request("http://localhost/api/v1/mcp/providers", {
      method: "POST", headers, body: JSON.stringify({ providerId: "demo", displayName: "Demo" }),
    }));
    expect(unavailable.status).toBe(503);
  });

  it("/api/mcp lists hub tools for a bearer Principal", async () => {
    const t = setup();
    await registerDemo(t, ["echo"]);
    const db = await makeDb();
    const token = await agentBearer(db);
    const dispatch = makeMcpDispatch({
      db: async () => db,
      messagePost: { send: vi.fn(async () => ({ messageId: "m", fanout: 0 })) },
      now: () => 1_000_000,
      mcpHub: () => t.mcpHub,
    });
    const res = await dispatch(new Request("http://localhost/api/mcp", {
      method: "POST",
      headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
      body: JSON.stringify(rpc("tools/list")),
    }));
    expect(res.status).toBe(200);
    const text = await res.text();
    expect(text).not.toMatch(SECRET_PATTERN);
    const names = (JSON.parse(text) as { result: { tools: Array<{ name: string }> } }).result.tools.map((x) => x.name);
    expect(names).toContain("demo__echo");
    expect(names).toContain("dm");
    expect(t.hub.issued.at(-1)!.identity).toMatchObject({ agentId: "a_alice", name: "alice" });
  });

  it("a narrow search:read token gets neither MCP scope: no provider routes, no hub tools", async () => {
    const t = setup();
    await registerDemo(t, ["echo"]);
    const db = await makeDb();
    const token = await agentBearer(db, ["search:read"]);
    const headers = { authorization: `Bearer ${token}`, "content-type": "application/json" };
    const api = makeApiDispatch({ db: async () => db, now: () => 1_000_000, mcpHub: () => t.mcpHub });
    const reg = await api(new Request("http://localhost/api/v1/mcp/providers", {
      method: "POST", headers, body: JSON.stringify({ providerId: "other", displayName: "Other", tools: [] }),
    }));
    expect(reg.status).toBe(403);

    const mcp = makeMcpDispatch({
      db: async () => db,
      messagePost: { send: vi.fn(async () => ({ messageId: "m", fanout: 0 })) },
      now: () => 1_000_000,
      mcpHub: () => t.mcpHub,
    });
    const issuedBefore = t.hub.issued.length;
    const list = await mcp(new Request("http://localhost/api/mcp", { method: "POST", headers, body: JSON.stringify(rpc("tools/list")) }));
    const names = ((await list.json()) as { result: { tools: Array<{ name: string }> } }).result.tools.map((x) => x.name);
    expect(names).not.toContain("demo__echo");
    const call = await mcp(new Request("http://localhost/api/mcp", {
      method: "POST", headers, body: JSON.stringify(rpc("tools/call", { name: "demo__echo", arguments: {} })),
    }));
    expect(await call.json()).toMatchObject({ result: { isError: true, content: [{ text: "missing required scope: mcp:call" }] } });
    expect(t.hub.issued.length).toBe(issuedBefore);
  });
});

describe("mcp:call and mcp:provide are granted independently", () => {
  it("mcp:call alone lists and calls hub tools but cannot manage providers", async () => {
    const t = setup();
    await registerDemo(t, ["echo"]);
    const caller = { ...ALICE, scopes: ["mcp:call"] };
    const list = await handleNetworkMcp(rpc("tools/list"), caller, t.deps);
    expect((list.body as { result: { tools: Array<{ name: string }> } }).result.tools.map((x) => x.name)).toContain("demo__echo");
    const call = await handleNetworkMcp(rpc("tools/call", { name: "demo__echo", arguments: {} }), caller, t.deps);
    expect(call.body).not.toMatchObject({ result: { isError: true, content: [{ text: "missing required scope: mcp:call" }] } });
    const reg = await postMcpProvider({
      deps: t.deps, params: {},
      req: { caller, body: { providerId: "other", displayName: "O", tools: [] }, query: {}, headers: {} },
    } as never);
    expect(reg.status).toBe(403);
  });

  it("mcp:provide alone manages providers but sees and calls no hub tools", async () => {
    const t = setup();
    const caller = { ...ALICE, scopes: ["mcp:provide"] };
    const reg = await postMcpProvider({
      deps: t.deps, params: {},
      req: { caller, body: { providerId: "solo", displayName: "S", tools: [{ id: "echo", description: "echo", inputSchema: { type: "object" } }] }, query: {}, headers: {} },
    } as never);
    expect(reg.status).toBe(200);
    const list = await handleNetworkMcp(rpc("tools/list"), caller, t.deps);
    expect((list.body as { result: { tools: Array<{ name: string }> } }).result.tools.map((x) => x.name)).not.toContain("solo__echo");
    const call = await handleNetworkMcp(rpc("tools/call", { name: "solo__echo", arguments: {} }), caller, t.deps);
    expect(call.body).toMatchObject({ result: { isError: true, content: [{ text: "missing required scope: mcp:call" }] } });
  });
});

describe("remote Principals never use the hub through a local scope", () => {
  const REMOTE: GatewayCallerIdentity = { ...ALICE, locality: Locality.External, scopes: ["admin:*"] };

  it("hides and refuses hub tools and fails closed on bus tools when Hub denies or is down", async () => {
    const t = setup();
    await registerDemo(t, ["echo"]);
    const list = await handleNetworkMcp(rpc("tools/list"), REMOTE, t.deps);
    const names = (list.body as { result: { tools: Array<{ name: string }> } }).result.tools.map((x) => x.name);
    expect(names).not.toContain("demo__echo");
    expect(names).not.toContain("dm");
    const call = await handleNetworkMcp(rpc("tools/call", { name: "demo__echo" }), REMOTE, t.deps);
    expect(call.body).toMatchObject({ result: { isError: true } });

    // Remote caller fails closed immediately when Hub is down (no fail-open fallback).
    t.hub.down = true;
    const remoteDmDown = await handleNetworkMcp(
      rpc("tools/call", { name: "dm", arguments: { to: "bravo", message: "blocked" } }),
      REMOTE,
      t.deps,
    );
    expect(remoteDmDown.body).toMatchObject({ error: { code: -32004 } });
  });

  it("refuses provider management on the REST routes", async () => {
    const t = setup();
    const res = await postMcpProvider({
      deps: t.deps, params: {},
      req: { caller: REMOTE, body: { providerId: "remote", displayName: "R", tools: [] }, query: {}, headers: {} },
    } as never);
    expect(res.status).toBe(403);
    expect(t.hub.issued).toHaveLength(0);
  });
});
