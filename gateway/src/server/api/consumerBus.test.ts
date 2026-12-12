// @vitest-environment node
import { describe, expect, it, vi } from "vitest";
import { Kind, Tier } from "@shared/types";
import { createGatewayNowStore } from "../now/nowStore.mjs";
import { startStatusPublisher } from "../projection/statusPublisher";
import { GATEWAY_SERVICE_IPC_CALLER, type callDaemonQuery } from "../daemon/ipc";
import { handle, type ApiDeps, type ApiRequest } from "./router";

const caller = { name: "alice", project: "default", kind: Kind.Agent, tier: Tier.Agent, agentId: "a_alice" };
const envelope = { to: "worker", payload: "AP+A", headers: { priority: "urgent", x: "  keep  " }, ttlMs: 30_000 };
const request = (operation: string, body: unknown): ApiRequest => ({
  method: "POST", path: "/api/v1/bus/" + operation, headers: {}, query: {}, caller, body,
});
const fixture = () => {
  const daemonQuery = vi.fn(async () => ({ id: "receipt" }));
  const callRpc = vi.fn(async () => ({ id: "peer-receipt" }));
  const deps = { daemonQuery, peerLinks: () => ({ localNodeName: "here", callRpc }) } as unknown as ApiDeps;
  return { daemonQuery, callRpc, deps };
};

describe("T-1293 consumer bus", () => {
  it("publishes a bounded local presence snapshot and matching removal without private runtime data", async () => {
    const store = createGatewayNowStore();
    store.upsertIdentity({ agentId: "a_one", name: "one" });
    store.upsertRuntime({ agentId: "a_one", runtimeId: "r_one", sessionId: "s_one",
      mode: "headless", harness: "claude", active: true, presence: "online", cwd: "private" });
    store.markHydrated(true);
    const values: Record<string, unknown>[] = [];
    const query = vi.fn(async (_method: string, body: { payload: string }) => {
      values.push(JSON.parse(Buffer.from(body.payload, "base64").toString("utf8")));
    });
    const stop = startStatusPublisher(store, query as unknown as typeof callDaemonQuery);
    try {
      await vi.waitFor(() => expect(values).toHaveLength(1));
      expect(values[0]).toMatchObject({ agentId: "a_one", name: "one", presence: "online" });
      expect(JSON.stringify(values)).not.toContain("private");
      expect(query).toHaveBeenCalledWith("bus.publishStatus", expect.objectContaining({
        channel: "sys.agent.status", key: "a_one", ttlMs: 60000,
      }), GATEWAY_SERVICE_IPC_CALLER, expect.anything());
      store.removeIdentity("a_one");
      await vi.waitFor(() => expect(values.at(-1)).toEqual({ agentId: "a_one", removed: true }));
    } finally { stop(); }
  });

  it.each(["register", "receive", "ack", "nack", "create", "subscribe", "dlq"])(
    "passes the authenticated principal to bus.%s", async operation => {
      const { deps, daemonQuery } = fixture();
      const params = { name: "alice" };
      const result = await handle(request(operation, params), deps);
      expect(result.status).toBe(200);
      expect(daemonQuery).toHaveBeenCalledWith("bus." + operation, params, caller);
    },
  );
  it("does not rewrite opaque bytes or headers, including for an explicitly local destination", async () => {
    const { deps, daemonQuery, callRpc } = fixture();
    expect((await handle(request("send", { ...envelope, to: "worker@here" }), deps)).status).toBe(200);
    expect(daemonQuery).toHaveBeenCalledWith("bus.send", envelope, caller);
    expect(callRpc).not.toHaveBeenCalled();
  });
  it("routes by node alone, returns remote admission and never falls back to local delivery", async () => {
    const { deps, daemonQuery, callRpc } = fixture();
    const req = request("send", { ...envelope, to: "worker@away" });
    expect((await handle(req, deps)).body).toEqual({ id: "peer-receipt" });
    expect(callRpc).toHaveBeenCalledWith("away", "bus.send", expect.objectContaining({ body: envelope, from: "alice" }));
    callRpc.mockRejectedValueOnce(new Error("not connected"));
    expect((await handle(req, deps)).status).toBe(503);
    expect(daemonQuery).not.toHaveBeenCalled();
  });
  it("routes channel traffic by node and scopes system status to the authenticated node", async () => {
    const { deps, daemonQuery, callRpc } = fixture();
    const channel = { channel: "shared@away", payload: "AP+A", key: "k" };
    await handle(request("send", channel), deps);
    expect(callRpc).toHaveBeenCalledWith("away", "bus.send", expect.objectContaining({
      body: { ...channel, channel: "shared" },
    }));
    const store = createGatewayNowStore();
    store.upsertIdentity({ agentId: "a_alice", name: "alice" });
    store.markHydrated(true);
    deps.nowStore = store;
    const row = { key: "a_alice", origin: "nexus@other", expiresAt: Date.now() + 1000, sequence: 8 };
    const page = { cursor: 9, deliveries: [row, { ...row, key: "a_private" }, { ...row, expiresAt: 0 }] };
    callRpc.mockResolvedValueOnce(page as unknown as { id: string });
    expect((await handle(request("receive", { channel: "sys.agent.status@away" }), deps)).body).toEqual({
      cursor: 9, deliveries: [{ ...row, origin: "nexus@away" }],
    });
    expect(daemonQuery).not.toHaveBeenCalled();
  });
  it("does not resolve malformed multi-hop addresses or accept producer-supplied origins", async () => {
    const { deps, daemonQuery, callRpc } = fixture();
    for (const body of [{ ...envelope, to: "worker@a@b" }, { ...envelope, origin: "nexus@here" }]) {
      expect((await handle(request("send", body), deps)).status).toBe(400);
    }
    expect(daemonQuery).not.toHaveBeenCalled();
    expect(callRpc).not.toHaveBeenCalled();
  });
});
