import { createClient } from "@libsql/client";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it, vi } from "vitest";

import type { BlockingHookRequest, BlockingHookRegistration } from "../hooks/blockingOutboundGate";
import { HotCacheStore } from "../recording/hotCacheSqlite";
import { migrateGatewayStore } from "../store/migrations";
import { GatewayHotCacheCursorRepo } from "../store/repos/hotCacheCursors";
import { InMemoryHookVerdictRepo } from "../store/repos/hookVerdicts";
import { SessionFanoutHub, encodeCursor, type SessionFanoutFrame } from "./sessionFanout";

const binding = (sessionId: string) => ({ agentId: "a_real", sessionId });
const text = (id: number): SessionFanoutFrame => ({
  lane: "agent", epoch: "trusted-boot", id, cursor: encodeCursor("trusted-boot", id),
  event: { type: "agent.update", sessionId: "s_real", kind: "text", data: { text: "raw" } },
});
function source(ringLimit = 512) {
  let emit!: (frame: SessionFanoutFrame) => void;
  const close = vi.fn();
  const fanout = new SessionFanoutHub((_id, handlers) => {
    emit = handlers.onFrame;
    return { ready: Promise.resolve(), daemonBootId: () => "trusted-boot", close };
  }, ringLimit);
  return { fanout, emit: (frame: SessionFanoutFrame) => emit(frame), close };
}
function hook(evaluate: BlockingHookRegistration["handler"]["evaluate"]): BlockingHookRegistration {
  return { id: "policy", timeoutMs: 20_000, acl: { agents: ["a_real"], eventKinds: ["text"] }, handler: { evaluate } };
}
function modified(req: BlockingHookRequest, forge = false) {
  const payload = req.payload as { frame: Extract<SessionFanoutFrame, { lane: "agent" }> };
  return {
    verdict: "modify",
    payload: {
      ...payload,
      frame: {
        ...payload.frame,
        ...(forge ? { epoch: "forged-boot", id: 900_000, cursor: "forged-cursor" } : {}),
        event: { ...payload.frame.event, ...(forge ? { sessionId: "s_stolen" } : {}), data: { text: "redacted" } },
      },
    },
  };
}

describe("configured fanout policy lifecycle and durable frame identity", () => {
  it("preserves truly unconfigured raw delivery", async () => {
    const { fanout, emit } = source();
    const deliver = vi.fn();
    const sub = fanout.subscribe("s_real", { view: "nexus", onFrame: deliver });
    await sub.ready; emit(text(1));
    expect(deliver).toHaveBeenCalledWith(text(1));
    sub.close();
  });

  it("never falls through during pending startup or failed startup", async () => {
    const store = new HotCacheStore({ inMemory: true });
    const { fanout, emit } = source();
    const deliver = vi.fn(); const onError = vi.fn();
    const sub = fanout.subscribe("s_real", { view: "nexus", onFrame: deliver, onError });
    await sub.ready;
    let rejectStart!: (error: Error) => void;
    const entered = new Promise<void>((_resolve, reject) => { rejectStart = reject; });
    vi.spyOn(store, "registerConsumer").mockImplementation(() => entered as never);
    const starting = fanout.attachOutboundGate({ store, hooks: [hook(async () => ({ verdict: "allow" }))], resolveBinding: binding });
    const rejected = expect(starting).rejects.toThrow("startup unavailable");
    emit(text(1));
    expect(deliver).not.toHaveBeenCalled();
    rejectStart(new Error("startup unavailable"));
    await rejected;
    emit(text(2));
    expect(deliver).not.toHaveBeenCalled(); expect(onError).toHaveBeenCalledTimes(2);
    sub.close(); await fanout.detachOutboundGate(); await store.close();
  });

  it("does not bypass an attached closed store", async () => {
    const store = new HotCacheStore({ inMemory: true });
    const { fanout, emit } = source();
    await fanout.attachOutboundGate({ store, hooks: [hook(async () => ({ verdict: "allow" }))], resolveBinding: binding });
    const deliver = vi.fn(); const onError = vi.fn();
    const sub = fanout.subscribe("s_real", { view: "nexus", onFrame: deliver, onError });
    await sub.ready; await store.close(); emit(text(1));
    expect(deliver).not.toHaveBeenCalled(); expect(onError).toHaveBeenCalled();
    sub.close(); await fanout.detachOutboundGate();
  });

  it("keeps policy reserved while close waits for a hook and after it completes", async () => {
    const store = new HotCacheStore({ inMemory: true });
    const { fanout, emit } = source();
    let entered!: () => void; let release!: () => void;
    const enteredPromise = new Promise<void>(resolve => { entered = resolve; });
    const held = new Promise<void>(resolve => { release = resolve; });
    await fanout.attachOutboundGate({ store, resolveBinding: binding, hooks: [hook(async () => {
      entered(); await held; return { verdict: "allow" };
    })] });
    const deliver = vi.fn(); const onError = vi.fn();
    const sub = fanout.subscribe("s_real", { view: "nexus", onFrame: deliver, onError });
    await sub.ready; emit(text(1)); await enteredPromise;
    const closing = fanout.detachOutboundGate();
    emit(text(2)); expect(deliver).not.toHaveBeenCalled();
    release(); await closing;
    emit(text(3)); expect(deliver).not.toHaveBeenCalled(); expect(onError).toHaveBeenCalledTimes(2);
    sub.close(); await store.close();
  });

  it("refreshes existing session bindings during reconfiguration and never reads producer agentId", async () => {
    const store = new HotCacheStore({ inMemory: true });
    const { fanout, emit } = source();
    const deliver = vi.fn();
    const sub = fanout.subscribe("s_real", { view: "nexus", onFrame: deliver });
    await sub.ready;
    const evaluate = vi.fn(async () => ({ verdict: "block" }));
    await fanout.attachOutboundGate({ store, hooks: [hook(evaluate)], resolveBinding: binding });
    emit(text(1)); await fanout.drainOutboundGate();
    expect(evaluate.mock.calls).toHaveLength(1);
    let release!: (binding: { agentId: string; sessionId: string }) => void;
    const nextBinding = new Promise<{ agentId: string; sessionId: string }>(resolve => { release = resolve; });
    const replacing = fanout.attachOutboundGate({
      store, hooks: [{ ...hook(evaluate), acl: { agents: ["a_next"], eventKinds: ["text"] } }],
      resolveBinding: () => nextBinding,
    });
    emit(text(2));
    release({ agentId: "a_next", sessionId: "s_real" }); await replacing;
    emit(text(3)); await fanout.drainOutboundGate();
    expect(evaluate).toHaveBeenCalledTimes(2);
    expect((evaluate.mock.calls[1] as unknown as [BlockingHookRequest])[0].agentId).toBe("a_next");
    expect(deliver.mock.calls.map(([frame]) => frame.id)).toEqual([1, 3]);
    sub.close(); await fanout.detachOutboundGate(); await store.close();
  });

  it("uses durable metadata beyond 4096 pending events and still permits legitimate content modification", async () => {
    const store = new HotCacheStore({ inMemory: true });
    const { fanout, emit } = source();
    let release!: () => void; let entered!: () => void;
    const held = new Promise<void>(resolve => { release = resolve; });
    const firstEntered = new Promise<void>(resolve => { entered = resolve; });
    await fanout.attachOutboundGate({ store, resolveBinding: binding, hooks: [hook(async req => {
      if (req.seq === 1) { entered(); await held; }
      return modified(req, req.seq === 1);
    })] });
    const delivered: SessionFanoutFrame[] = [];
    const sub = fanout.subscribe("s_real", { view: "nexus", onFrame(frame) { delivered.push(frame); } });
    await sub.ready; emit(text(1)); await firstEntered;
    for (let id = 2; id <= 4_098; id++) emit(text(id));
    expect(fanout.outboundGateStatus()?.pendingEvents).toBe(4_098);
    release(); await fanout.drainOutboundGate();
    expect(delivered).toHaveLength(4_098);
    expect(delivered[0]).toMatchObject({ lane: "agent", epoch: "trusted-boot", id: 1, cursor: encodeCursor("trusted-boot", 1), event: { sessionId: "s_real", kind: "hook_blocked" } });
    expect(delivered.at(-1)).toMatchObject({ lane: "agent", epoch: "trusted-boot", id: 4_098, cursor: encodeCursor("trusted-boot", 4_098), event: { sessionId: "s_real", data: { text: "redacted" } } });
    expect(JSON.stringify(delivered)).not.toContain("forged-");
    const original = JSON.parse(store.readAfter({ afterSeq: 0, limit: 1 })[0]!.payload.toString("utf8"));
    expect(original.frame).toEqual(text(1));
    sub.close(); await fanout.detachOutboundGate(); await store.close();
  }, 30_000);

  it("retains startup backlog until the first subscriber owns its session ring", async () => {
    const store = new HotCacheStore({ inMemory: true });
    store.append({
      laneKey: 'gate:["a_real","s_real"]', eventKind: "text", invocationId: "recovered-first",
      payload: { protocol: "nexus.agent-hook/v1", invocationId: "recovered-first", binding: binding("s_real"), frame: text(1) },
    });
    const { fanout } = source();
    await fanout.attachOutboundGate({ store, resolveBinding: binding, hooks: [hook(async req => modified(req))] });
    await vi.waitFor(() => expect(fanout.outboundGateStatus()?.status).toBe("degraded"));
    expect(fanout.outboundGateStatus()?.pendingEvents).toBe(1);
    expect(store.consumerHealth("outbound-blocking-gate")?.lastSeq).toBe(0);
    const delivered: SessionFanoutFrame[] = [];
    const sub = fanout.subscribe("s_real", { view: "nexus", onFrame(frame) { delivered.push(frame); } });
    try {
      await sub.ready;
      await fanout.drainOutboundGate();
      expect(delivered).toHaveLength(1);
      expect(delivered[0]).toMatchObject({ lane: "agent", epoch: "trusted-boot", id: 1, cursor: encodeCursor("trusted-boot", 1), event: { sessionId: "s_real", data: { text: "redacted" } } });
      expect(store.consumerHealth("outbound-blocking-gate")?.lastSeq).toBe(1);
    } finally { sub.close(); await fanout.detachOutboundGate(); await store.close(); }
  });

  it("recovers blocked transport identity and legitimate content changes after a real store restart", async () => {
    const root = await mkdtemp(join(tmpdir(), "fanout-policy-replay-"));
    const db = createClient({ url: ":memory:" });
    await migrateGatewayStore(db);
    const cursors = new GatewayHotCacheCursorRepo(db);
    const store1 = new HotCacheStore({ rootDir: root, cursorStore: cursors });
    const first = source();
    let entered!: () => void;
    const firstEntered = new Promise<void>(resolve => { entered = resolve; });
    await first.fanout.attachOutboundGate({ store: store1, resolveBinding: binding, hooks: [hook(async (_req, { signal }) => {
      entered();
      await new Promise<void>((_resolve, reject) => signal.addEventListener("abort", () => reject(new Error("aborted")), { once: true }));
      return { verdict: "allow" };
    })] });
    const sub1 = first.fanout.subscribe("s_real", { view: "nexus", onFrame() {} });
    await sub1.ready; first.emit(text(1)); first.emit(text(2)); await firstEntered;
    sub1.close(); await first.fanout.detachOutboundGate(); await store1.close();
    const store2 = new HotCacheStore({ rootDir: root, cursorStore: cursors });
    const second = source();
    const delivered: SessionFanoutFrame[] = [];
    const sub2 = second.fanout.subscribe("s_real", { view: "nexus", onFrame(frame) { delivered.push(frame); } });
    await sub2.ready;
    try {
      await second.fanout.attachOutboundGate({ store: store2, verdictStore: new InMemoryHookVerdictRepo(), resolveBinding: binding, hooks: [hook(async req => modified(req, req.seq === 1))] });
      await second.fanout.drainOutboundGate();
      expect(delivered).toHaveLength(2);
      expect(delivered[0]).toMatchObject({ lane: "agent", epoch: "trusted-boot", id: 1, cursor: encodeCursor("trusted-boot", 1), event: { sessionId: "s_real", kind: "hook_blocked" } });
      expect(delivered[1]).toMatchObject({ lane: "agent", epoch: "trusted-boot", id: 2, cursor: encodeCursor("trusted-boot", 2), event: { sessionId: "s_real", data: { text: "redacted" } } });
    } finally {
      sub2.close(); await second.fanout.detachOutboundGate(); await store2.close(); db.close();
      await rm(root, { recursive: true, force: true });
    }
  });
});
