// @vitest-environment node
import { performance } from "node:perf_hooks";
import { afterEach, describe, expect, it, vi } from "vitest";
import { PeerLinkError, type PeerLinkManager } from "./manager";
import { sendDmWithReceiptRecovery } from "./dmReceiptRecovery";

describe("durable DM receipt recovery", () => {
  afterEach(() => { vi.restoreAllMocks(); vi.useRealTimers(); });
  function fixture() {
    const call = vi.fn<PeerLinkManager["callRpcForGeneration"]>();
    const ready = vi.fn<PeerLinkManager["waitForPeerReady"]>().mockResolvedValue(true);
    const current = vi.fn(async () => {});
    const params = { deliveryId: "original", toAgentId: "agent-exact", body: "original body" };
    const send = () => sendDmWithReceiptRecovery({ manager: {
      async callRpcForGeneration<T>(...args: Parameters<PeerLinkManager["callRpcForGeneration"]>): Promise<T> {
        return await call(...args) as T;
      }, waitForPeerReady: ready },
      node: "peer", generation: 7, deliveryId: "original", params, assertCurrentLink: current });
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
});
