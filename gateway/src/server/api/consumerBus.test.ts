// @vitest-environment node
import { describe, expect, it, vi } from "vitest";
import { Kind, Tier } from "@shared/types";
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
  it("does not resolve malformed multi-hop addresses or accept producer-supplied origins", async () => {
    const { deps, daemonQuery, callRpc } = fixture();
    for (const body of [{ ...envelope, to: "worker@a@b" }, { ...envelope, origin: "nexus@here" }]) {
      expect((await handle(request("send", body), deps)).status).toBe(400);
    }
    expect(daemonQuery).not.toHaveBeenCalled();
    expect(callRpc).not.toHaveBeenCalled();
  });
});
