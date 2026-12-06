// @vitest-environment node
import { createServer } from "node:http";
import { mkdtemp, rm } from "node:fs/promises";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { performance } from "node:perf_hooks";
import { pathToFileURL } from "node:url";
import WebSocket, { WebSocketServer } from "ws";
import { afterEach, describe, expect, it, vi } from "vitest";
import { GatewayChangeBus } from "@server/store/changeBus";
import { createGatewayStore } from "@server/store/client";
import { PeerLinkError, PeerLinkManager } from "./manager";
import { LINK_PROTOCOL_VERSION, PEER_PROTOCOL_VERSION } from "./protocol";
import { sendDmWithReceiptRecovery } from "./dmReceiptRecovery";

describe("durable DM receipt recovery", () => {
  afterEach(() => { vi.restoreAllMocks(); vi.useRealTimers(); });
  function fixture(recoveryTimeoutMs = 5_000) {
    const call = vi.fn<PeerLinkManager["callRpcForGeneration"]>();
    const ready = vi.fn<PeerLinkManager["waitForPeerReady"]>().mockResolvedValue(true);
    const current = vi.fn(async () => {});
    const params = { deliveryId: "original", toAgentId: "agent-exact", body: "original body" };
    const send = () => sendDmWithReceiptRecovery({ manager: {
      async callRpcForGeneration<T>(...args: Parameters<PeerLinkManager["callRpcForGeneration"]>): Promise<T> {
        return await call(...args) as T;
      }, waitForPeerReady: ready },
      node: "peer", generation: 7, deliveryId: "original", params, assertCurrentLink: current, recoveryTimeoutMs });
    return { call, ready, current, params, send };
  }

  it.each(["peer_unreachable", "peer_timeout"])("recovers %s with the exact frozen request and generation", async code => {
    const f = fixture();
    f.call.mockImplementationOnce(async () => {
      f.params.body = "mutated while waiting";
      throw new PeerLinkError(code, "lost response", 503);
    }).mockResolvedValueOnce({ messageId: "durable-original" });
    await expect(f.send()).resolves.toEqual({ messageId: "durable-original" });
    expect(f.call).toHaveBeenCalledTimes(2);
    expect(f.call.mock.calls[0]!.slice(0, 4)).toEqual(f.call.mock.calls[1]!.slice(0, 4));
    expect(f.call.mock.calls[1]![3]).toEqual({ deliveryId: "original", toAgentId: "agent-exact", body: "original body" });
    expect(f.current).toHaveBeenCalledTimes(2);
  });

  it("does not retry an initial definitive application refusal", async () => {
    const f = fixture();
    f.call.mockRejectedValue(new PeerLinkError("dm_target_not_found", "recipient not found", 404));
    await expect(f.send()).rejects.toMatchObject({ code: "dm_target_not_found", status: 404 });
    expect(f.call).toHaveBeenCalledTimes(1);
    expect(f.ready).not.toHaveBeenCalled();
  });

  it("does not replay a legacy name-only DM without an immutable recipient", async () => {
    const f = fixture();
    f.params.toAgentId = "";
    f.call.mockRejectedValueOnce(new PeerLinkError("peer_timeout", "timeout", 504));
    await expect(f.send()).rejects.toMatchObject({ code: "peer_delivery_uncertain" });
    expect(f.call).toHaveBeenCalledTimes(1);
  });

  it("does not resend after the original link authority changes", async () => {
    const f = fixture();
    f.call.mockRejectedValueOnce(new PeerLinkError("peer_unreachable", "replaced", 503));
    f.current.mockResolvedValueOnce(undefined).mockRejectedValue(new Error("revoked or renamed link"));
    await expect(f.send()).rejects.toMatchObject({ code: "peer_delivery_uncertain", status: 504 });
    expect(f.call).toHaveBeenCalledTimes(1);
  });

  it("reports uncertainty, not not-delivered, when the peer stays unavailable", async () => {
    const f = fixture();
    f.call.mockRejectedValueOnce(new PeerLinkError("peer_timeout", "timeout", 504));
    f.ready.mockResolvedValue(false);
    await expect(f.send()).rejects.toMatchObject({ code: "peer_delivery_uncertain", extra: { deliveryId: "original" } });
    expect(f.call).toHaveBeenCalledTimes(1);
  });

  it("bounds repeated replacements and never converts a later refusal into definite non-delivery", async () => {
    const f = fixture();
    f.call.mockRejectedValue(new PeerLinkError("peer_unreachable", "replaced", 503));
    await expect(f.send()).rejects.toMatchObject({ code: "peer_delivery_uncertain" });
    expect(f.call).toHaveBeenCalledTimes(3);
    const other = fixture();
    other.call.mockRejectedValueOnce(new PeerLinkError("peer_timeout", "timeout", 504))
      .mockRejectedValueOnce(new PeerLinkError("dm_target_not_found", "recipient replaced", 404));
    await expect(other.send()).rejects.toMatchObject({ code: "peer_delivery_uncertain" });
    expect(other.call).toHaveBeenCalledTimes(2);
  });

  it.each(["held", "never"])("bounds a %s final authority lookup without a late send", async mode => {
    vi.useFakeTimers();
    let now = 0;
    vi.spyOn(performance, "now").mockImplementation(() => now);
    const f = fixture();
    let release!: () => void;
    const held = new Promise<void>(resolve => { release = resolve; });
    f.current.mockResolvedValueOnce(undefined).mockImplementationOnce(() => held);
    f.call.mockRejectedValueOnce(new PeerLinkError("peer_unreachable", "replaced", 503));
    let settled = false;
    const outcome = f.send().then(value => ({ value, error: undefined }), error => ({ value: undefined, error }));
    void outcome.then(() => { settled = true; });
    await vi.advanceTimersByTimeAsync(0);
    expect(f.current).toHaveBeenCalledTimes(2);
    now = 5001;
    await vi.advanceTimersByTimeAsync(5001);
    expect(settled).toBe(true);
    expect((await outcome).error).toMatchObject({ code: "peer_delivery_uncertain" });
    if (mode === "held") { release(); await vi.advanceTimersByTimeAsync(0); }
    expect(f.call).toHaveBeenCalledTimes(1);
  });

  it("checks the deadline synchronously after the final authority lookup, before RPC transmission", async () => {
    let now = 0;
    vi.spyOn(performance, "now").mockImplementation(() => now);
    const f = fixture();
    f.current.mockImplementation(async () => {
      if (f.ready.mock.calls.length > 0) now = 5001;
    });
    f.call.mockRejectedValueOnce(new PeerLinkError("peer_timeout", "timeout", 504));
    await expect(f.send()).rejects.toMatchObject({ code: "peer_delivery_uncertain" });
    expect(f.call).toHaveBeenCalledTimes(1);
  });

  it("bounds a never-returning readiness wait under the same recovery deadline", async () => {
    vi.useFakeTimers();
    let now = 0;
    vi.spyOn(performance, "now").mockImplementation(() => now);
    const f = fixture();
    f.call.mockRejectedValueOnce(new PeerLinkError("peer_timeout", "timeout", 504));
    f.ready.mockImplementationOnce(() => new Promise<boolean>(() => {}));
    let settled = false;
    const outcome = f.send().catch(error => error);
    void outcome.then(() => { settled = true; });
    await vi.advanceTimersByTimeAsync(0);
    now = 5001;
    await vi.advanceTimersByTimeAsync(5001);
    expect(settled).toBe(true);
    expect(await outcome).toMatchObject({ code: "peer_delivery_uncertain" });
    expect(f.call).toHaveBeenCalledTimes(1);
  });

  it("detects and recycles a half-open stalled socket on peer_timeout without burning recovery on the dead socket, while preserving live sockets", async () => {
    const folder = await mkdtemp(join(tmpdir(), "dm-stalled-recovery-"));
    const db = await createGatewayStore({ url: pathToFileURL(join(folder, "peer.sqlite")).href });
    const bus = new GatewayChangeBus();
    let fakeNow = 1_000_000;
    const manager = new PeerLinkManager({
      db: () => db,
      localNodeName: "desk",
      machineIdReader: () => `machine-${folder}`,
      changeBus: bus,
      reconnectInitialMs: 50,
      reconnectMaxMs: 100,
      pingIntervalMs: 500,
      now: () => fakeNow,
    });

    const wss = new WebSocketServer({ noServer: true });
    const server = createServer((_req, res) => { res.statusCode = 404; res.end(); });
    server.on("upgrade", (req, socket, head) => {
      wss.handleUpgrade(req, socket, head, (ws) => wss.emit("connection", ws, req));
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", () => resolve()));
    const port = (server.address() as AddressInfo).port;
    const remoteNodeId = "d315b98b-8ba2-4aba-952b-e824183758c8";
    let connCount = 0;
    const sockets = new Set<WebSocket>();
    wss.on("connection", (ws) => {
      sockets.add(ws);
      const connIndex = ++connCount;
      ws.on("message", (raw) => {
        const frame = JSON.parse(String(raw)) as { t?: string; id?: string; method?: string; ts?: number };
        if (frame.t === "peer.hello") {
          ws.send(JSON.stringify({
            t: "peer.welcome",
            version: PEER_PROTOCOL_VERSION,
            linkProtocolVersion: LINK_PROTOCOL_VERSION,
            node: "box2",
            nodeId: remoteNodeId,
            ownerName: "owner",
            fingerprint: "fp-box2",
            approvalState: "approved",
            capabilities: ["roster", "bus"],
          }));
        } else if (frame.t === "peer.ping") {
          // Connection 1 simulates a half-open blackholed socket (ignores pings and RPCs);
          // Connection 2 is healthy and answers pings.
          if (connIndex >= 2) {
            ws.send(JSON.stringify({ t: "peer.pong", ts: frame.ts }));
          }
        } else if (frame.t === "rpc.request" && frame.method === "bus.dm.send") {
          if (connIndex >= 2) {
            ws.send(JSON.stringify({
              t: "rpc.response",
              id: frame.id,
              ok: true,
              result: { ok: true, messageId: "m_remote_recovered" },
            }));
          }
        }
      });
    });

    try {
      await manager.start();
      await manager.addOutboundLink("box2", `http://127.0.0.1:${port}`, "nxlink_stalled_recovery_123456", "owner", {
        expectedRemoteNodeId: remoteNodeId,
      });
      await vi.waitFor(() => expect(manager.isPeerConnected("box2")).toBe(true));

      // Advance fake clock past pingIntervalMs so socket 1 appears stale when initial RPC times out.
      fakeNow += 1_500;
      const result = await sendDmWithReceiptRecovery<{ ok: boolean; messageId: string }>({
        manager,
        node: "box2",
        generation: 1,
        deliveryId: "dm_stalled_1",
        params: { deliveryId: "dm_stalled_1", toAgentId: "a_box2_claude", body: "hello" },
        assertCurrentLink: async () => {},
        initialTimeoutMs: 250,
        recoveryTimeoutMs: 6_000,
      });
      expect(result).toEqual({ ok: true, messageId: "m_remote_recovered" });
      expect(connCount).toBe(2);

      // On the now-healthy connection 2, even if lastActivityAt is stale, a live peer answering
      // peer.ping must NOT be recycled.
      fakeNow += 1_500;
      const healthy = await manager.ensurePeerHealthyOrRecover("box2", 1, 3_000, { forceProbe: true });
      expect(healthy).toBe(true);
      expect(connCount).toBe(2);
    } finally {
      for (const s of sockets) s.terminate();
      await manager.stop();
      wss.close();
      await new Promise<void>((resolve) => server.close(() => resolve()));
      db.close();
      await rm(folder, { recursive: true, force: true });
    }
  });
});
