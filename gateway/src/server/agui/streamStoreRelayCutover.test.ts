import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";

import { removeTempPath } from "../../test/removeTempPath";
import { GatewayStreamDb } from "../store/streamDb";
import {
  SessionFanoutHub,
  encodeCursor,
  type FanoutSubscriber,
  type SessionFanoutFrame,
} from "../stream/sessionFanout";
import {
  loadAgentSessionSnapshot,
  materializedCursorForStreamAfter,
  resetLiveSessionSnapshotBuffersForTests,
} from "./agentSessionProjection";
import {
  createStreamStoreRelay,
  createStoreBackedAgentSessionRelay,
  observeRawStream,
} from "./streamStoreRelay";
import type { WsEvent } from "@shared/types";

describe("agui stream cutover (live raw SSE + stream.db snapshot/cursor recovery)", () => {
  const tempPaths: string[] = [];

  afterEach(async () => {
    resetLiveSessionSnapshotBuffersForTests();
    while (tempPaths.length > 0) {
      await removeTempPath(tempPaths.pop()!);
    }
  });

  function makeStreamDb(): { db: GatewayStreamDb; dbPath: string } {
    const dbPath = join(tmpdir(), `nexus-agui-stream-${randomUUID()}.db`);
    tempPaths.push(dbPath);
    return { db: new GatewayStreamDb({ dbPath, flushIntervalMs: 50 }), dbPath };
  }

  it("streams live terminal frames and gaps over observeRawStream and unsubscribes on cancel", async () => {
    let activeSubscriber: FanoutSubscriber | undefined;
    const closeSpy = vi.fn();
    const fakeFanout: Pick<SessionFanoutHub, "subscribe"> = {
      subscribe(_sessionId, subscriber) {
        activeSubscriber = subscriber;
        return {
          ready: Promise.resolve(),
          close: closeSpy,
        };
      },
    };

    const stream = observeRawStream("s_alpha", { fanout: fakeFanout, afterId: 1 });
    const reader = stream.getReader();
    const decoder = new TextDecoder();

    expect(activeSubscriber?.view).toBe("terminal");
    expect(activeSubscriber?.legacyAfterId).toBe("1");

    // Older or equal id is skipped; newer ids emit raw SSE events.
    activeSubscriber!.onFrame({
      lane: "terminal",
      epoch: "boot-1",
      id: 1,
      cursor: "c1",
      chunkBase64: Buffer.from("stale").toString("base64"),
      encoding: "base64",
    });
    activeSubscriber!.onFrame({
      lane: "terminal",
      epoch: "boot-1",
      id: 2,
      cursor: "c2",
      chunkBase64: Buffer.from("hello-raw").toString("base64"),
      encoding: "base64",
    });
    activeSubscriber!.onFrame({
      lane: "gap",
      epoch: "boot-1",
      id: 3,
      cursor: "c3",
      reason: "ring_evicted",
    });

    const first = decoder.decode((await reader.read()).value);
    const second = decoder.decode((await reader.read()).value);
    expect(first).toContain("id: 2\nevent: raw\n");
    expect(first).toContain(Buffer.from("hello-raw").toString("base64"));
    expect(second).toContain("event: gap\n");
    expect(second).toContain("ring_evicted");

    await reader.cancel();
    expect(closeSpy).toHaveBeenCalledOnce();
  });

  it("hydrates snapshots and preserves afterId cursors from stream.db", async () => {
    const { db, dbPath } = makeStreamDb();
    db.enqueueSnapshot({
      sessionId: "s_alpha",
      agentId: "a_alpha",
      daemonEpoch: "boot-1",
      lastSeq: 42,
      snapshotJson: JSON.stringify({
        events: [
          { type: "TEXT_MESSAGE_CONTENT", messageId: "m1", delta: "restored from stream.db" },
        ],
        wsEvents: [
          { type: "agent.update", sessionId: "s_alpha", kind: "text", data: { text: "gap-repaired", streamEventId: 42 } },
          { type: "agent.update", sessionId: "s_alpha", kind: "turn_end", data: { streamEventId: 42 } },
        ],
      }),
      updatedAt: 1_780_000_042_000,
    });
    db.flushNow();
    db.close();

    const snapshot = await loadAgentSessionSnapshot("s_alpha", "Alpha", { storePath: dbPath });
    expect(snapshot.tailAfterId).toBe(42);
    expect(snapshot.tailCursor).toEqual({ finalizedAt: 1_780_000_042_000, rowid: 42 });
    expect(snapshot.events).toHaveLength(1);

    // Reconnect afterId must be preserved rather than zeroed out.
    const cursor = await materializedCursorForStreamAfter("s_alpha", 37, { storePath: dbPath });
    expect(cursor).toEqual({ finalizedAt: 1_780_000_042_000, rowid: 37 });

    // On daemonPush gap, createStoreBackedAgentSessionRelay replays the stream.db snapshot.
    const received: WsEvent[] = [];
    const relay = createStoreBackedAgentSessionRelay("s_alpha", {
      storePath: dbPath,
      streamAfterId: 10,
      fallbackPollMs: 60_000,
      daemonPushConnector: () => ({
        ready: Promise.resolve(),
        subscribe(_sub: unknown, handlers: { onFrame: (frame: Record<string, unknown>) => void }) {
          handlers.onFrame({ t: "gap", lane: "agent", sessionId: "s_alpha", reason: "evicted" });
          return () => {};
        },
        close() {},
      }) as never,
    })({
      onEvent(ev) {
        received.push(ev);
        return true;
      },
    });
    await relay.ready;
    expect(received.map((ev) => (ev as { kind?: string }).kind)).toEqual(["text", "turn_end"]);
    relay.close();
  });

  it("populates stream.db snapshots on live turn_end via enqueueSnapshot and never attaches a duplicate daemon push relay on silence fallback", async () => {
    const { db, dbPath } = makeStreamDb();
    let subscribeCalls = 0;
    let pushFrame: ((frame: Record<string, unknown>) => void) | undefined;

    const received: WsEvent[] = [];
    const relay = createStoreBackedAgentSessionRelay("s_live_snap", {
      streamDb: db,
      storePath: dbPath,
      streamAfterId: 0,
      fallbackPollMs: 15,
      daemonPushConnector: () => ({
        ready: Promise.resolve(),
        subscribe(_sub: unknown, handlers: { onFrame: (frame: Record<string, unknown>) => void }) {
          subscribeCalls += 1;
          pushFrame = handlers.onFrame;
          return () => {};
        },
        close() {},
      }) as never,
    })({
      onEvent(ev) {
        received.push(ev);
        return true;
      },
    });

    await relay.ready;
    expect(subscribeCalls).toBe(1);

    // Wait past the silence fallback timer: silence fallback must inspect stream.db ONLY and NEVER
    // open a second duplicate daemon push subscription!
    await new Promise((r) => setTimeout(r, 40));
    expect(subscribeCalls).toBe(1);

    // Emit live text + turn_end through the primary daemon push relay -> production writer calls
    // streamDb.enqueueSnapshot so loadAgentSessionSnapshot hydrates the finalized turn.
    pushFrame?.({
      t: "agent.update",
      sessionId: "s_live_snap",
      kind: "text",
      streamEventId: 50,
      data: { text: "finalized live answer" },
    });
    pushFrame?.({
      t: "agent.update",
      sessionId: "s_live_snap",
      kind: "turn_end",
      streamEventId: 51,
      data: {},
    });
    db.flushNow();

    const hydrated = await loadAgentSessionSnapshot("s_live_snap", "Alpha", { streamDb: db });
    expect(hydrated.tailAfterId).toBe(51);
    expect(hydrated.events).toHaveLength(1);
    expect((hydrated.events[0] as { delta?: string }).delta).toBe("finalized live answer");

    relay.close();
    db.close();
  });

  it("handles stale duplicate turn_end without mutating buffered text, repairs live->gap from last delivered cursor, and recovers 0-viewer catch-up + 2-viewer fanout cleanly", async () => {
    const { db, dbPath } = makeStreamDb();
    const emittedSnapshots: Array<{ seq: number; text: string }> = [];
    const origEnqueue = db.enqueueSnapshot.bind(db);
    db.enqueueSnapshot = (snap) => {
      const parsed = JSON.parse(snap.snapshotJson) as { text?: string };
      emittedSnapshots.push({ seq: snap.lastSeq, text: parsed.text ?? "" });
      origEnqueue(snap);
    };

    // 1. Exact stale-turn_end replay sequence: text5("hello") / end6 / text7("first") /
    // duplicate end6 / text8("second") / end9 -> MUST emit ONLY [6,"hello"] and [9,"firstsecond"]!
    let emitFrame: ((frame: SessionFanoutFrame) => void) | undefined;
    const daemonCatchupBuffer: SessionFanoutFrame[] = [
      {
        lane: "agent",
        epoch: "boot-r5",
        id: 5,
        cursor: encodeCursor("boot-r5", 5),
        event: { type: "agent.update", sessionId: "s_zero_to_live", kind: "text", data: { text: "zero-viewer-hello", streamEventId: 5 } } as WsEvent,
      },
      {
        lane: "agent",
        epoch: "boot-r5",
        id: 6,
        cursor: encodeCursor("boot-r5", 6),
        event: { type: "agent.update", sessionId: "s_zero_to_live", kind: "turn_end", data: { streamEventId: 6 } } as WsEvent,
      },
    ];
    const hub = new SessionFanoutHub(
      (sessionId, handlers) => {
        emitFrame = handlers.onFrame;
        return {
          ready: Promise.resolve().then(() => {
            if (sessionId === "s_zero_to_live") {
              // Simulate real daemon catch-up on first viewer subscribe after 0-viewer idle.
              for (const frame of daemonCatchupBuffer) handlers.onFrame(frame);
            }
          }),
          daemonBootId: () => "boot-r5",
          close() {},
        };
      },
      64,
      { streamDb: db },
    );

    // 1a. Real zero-viewer production path: 0 viewers while daemon buffers frames -> first viewer
    // subscribes -> daemon catch-up flows through commitFrame -> snapshot written once to stream.db
    // -> viewer disconnects (0 viewers) -> later cold load / repair recovers [6, "zero-viewer-hello"].
    const firstViewerFrames: SessionFanoutFrame[] = [];
    const subZero = hub.subscribe("s_zero_to_live", {
      view: "agui",
      onFrame: (f) => { firstViewerFrames.push(f); },
    });
    await subZero.ready;
    db.flushNow();
    subZero.close();
    expect(hub.upstreamCount()).toBe(0);
    expect(firstViewerFrames).toHaveLength(2);
    const zeroSnap = await loadAgentSessionSnapshot("s_zero_to_live", "Alpha", { streamDb: db });
    expect(zeroSnap.tailAfterId).toBe(6);
    expect((zeroSnap.events[0] as { delta?: string }).delta).toBe("zero-viewer-hello");

    // 2. Two simultaneous viewers on SessionFanoutHub + stale duplicate end6 mid-next-turn:
    emittedSnapshots.length = 0;
    const v1Frames: SessionFanoutFrame[] = [];
    const v2Frames: SessionFanoutFrame[] = [];
    const sub1 = hub.subscribe("s_two_viewers", { view: "agui", onFrame: (f) => { v1Frames.push(f); } });
    const sub2 = hub.subscribe("s_two_viewers", { view: "nexus", onFrame: (f) => { v2Frames.push(f); } });
    await Promise.all([sub1.ready, sub2.ready]);

    const sendAgent = (id: number, kind: "text" | "turn_end", text?: string) => {
      emitFrame!({
        lane: "agent",
        epoch: "boot-r5",
        id,
        cursor: encodeCursor("boot-r5", id),
        event: {
          type: "agent.update",
          sessionId: "s_two_viewers",
          kind,
          data: { ...(text !== undefined ? { text } : {}), streamEventId: id },
        } as WsEvent,
      });
    };

    sendAgent(5, "text", "hello");
    sendAgent(6, "turn_end");
    sendAgent(7, "text", "first");
    sendAgent(6, "turn_end"); // Stale duplicate end6 MUST be rejected before Math.max / buffer wipe!
    sendAgent(8, "text", "second");
    sendAgent(9, "turn_end");
    db.flushNow();

    // Direct equal-seq empty overwrite must also be rejected by streamDb.ts.
    origEnqueue({
      sessionId: "s_two_viewers",
      agentId: null,
      daemonEpoch: "boot-r5",
      lastSeq: 9,
      snapshotJson: JSON.stringify({ events: [], wsEvents: [{ type: "agent.update", sessionId: "s_two_viewers", kind: "turn_end", data: { streamEventId: 9 } }] }),
      updatedAt: Date.now(),
    });
    db.flushNow();

    expect(emittedSnapshots).toEqual([
      { seq: 6, text: "hello" },
      { seq: 9, text: "firstsecond" },
    ]);
    const twoSnap = db.getLatestSnapshot("s_two_viewers");
    expect(twoSnap?.lastSeq).toBe(9);
    expect(JSON.parse(twoSnap!.snapshotJson).text).toBe("firstsecond");

    // 3. Live -> gap WITHOUT resubscribe must repair strictly past lastDeliveredId (NOT initial 0)!
    const liveGapEvents: WsEvent[] = [];
    let pushLiveGap: ((frame: Record<string, unknown>) => void) | undefined;
    const liveGapRelay = createStoreBackedAgentSessionRelay("s_live_gap", {
      streamDb: db,
      storePath: dbPath,
      streamAfterId: 0,
      fallbackPollMs: 60_000,
      daemonPushConnector: () => ({
        ready: Promise.resolve(),
        subscribe(_sub: unknown, handlers: { onFrame: (frame: Record<string, unknown>) => void }) {
          pushLiveGap = handlers.onFrame;
          return () => {};
        },
        close() {},
      }) as never,
    })({
      onEvent(ev) {
        liveGapEvents.push(ev);
        return true;
      },
    });
    await liveGapRelay.ready;

    // Deliver live turn [5, 6] -> lastDeliveredId advances to 6 and stream.db holds [6, "turn-1"].
    pushLiveGap!({ t: "agent.update", sessionId: "s_live_gap", kind: "text", streamEventId: 5, data: { text: "turn-1" } });
    pushLiveGap!({ t: "agent.update", sessionId: "s_live_gap", kind: "turn_end", streamEventId: 6, data: {} });
    db.flushNow();
    expect(liveGapEvents).toHaveLength(2);

    // Gap arrives while stream.db still only has seq 6: MUST NOT re-emit turn-1!
    pushLiveGap!({ t: "gap", lane: "agent", sessionId: "s_live_gap", reason: "transient_gap" });
    expect(liveGapEvents).toHaveLength(2);

    // A newer turn [12, "turn-2"] lands in stream.db and a second gap arrives after live resumes ->
    // repair MUST deliver ONLY turn-2 (seq 12 > lastDeliveredId 6)!
    pushLiveGap!({ t: "agent.update", sessionId: "s_live_gap", kind: "text", streamEventId: 7, data: { text: "ping" } });
    origEnqueue({
      sessionId: "s_live_gap",
      agentId: null,
      daemonEpoch: "boot-r5",
      lastSeq: 12,
      snapshotJson: JSON.stringify({
        text: "turn-2",
        events: [],
        wsEvents: [
          { type: "agent.update", sessionId: "s_live_gap", kind: "text", data: { text: "turn-2", streamEventId: 12 } },
          { type: "agent.update", sessionId: "s_live_gap", kind: "turn_end", data: { streamEventId: 12 } },
        ],
      }),
      updatedAt: Date.now(),
    });
    db.flushNow();
    pushLiveGap!({ t: "gap", lane: "agent", sessionId: "s_live_gap", reason: "ring_evicted" });
    expect(liveGapEvents.slice(3).map((ev) => ({
      kind: (ev as { kind?: string }).kind,
      text: (ev as { data?: { text?: string } }).data?.text,
    }))).toEqual([
      { kind: "text", text: "turn-2" },
      { kind: "turn_end", text: undefined },
    ]);

    liveGapRelay.close();
    sub1.close();
    sub2.close();
    hub.close();
    db.close();
  });

  it("tracks completed snapshot seq and next unaccepted event across repeated resume() pulls and mid-snapshot backpressure", async () => {
    const { db } = makeStreamDb();
    db.enqueueSnapshot({
      sessionId: "s_pull_resume",
      agentId: null,
      daemonEpoch: "boot-r6",
      lastSeq: 12,
      snapshotJson: JSON.stringify({
        text: "turn-2",
        events: [],
        wsEvents: [
          { type: "agent.update", sessionId: "s_pull_resume", kind: "text", data: { text: "turn-2", streamEventId: 12 } },
          { type: "agent.update", sessionId: "s_pull_resume", kind: "turn_end", data: { streamEventId: 12 } },
        ],
      }),
      updatedAt: 1_780_000_012_000,
    });
    db.flushNow();

    // 1. Repeated resume() after accepting all events (simulating _sseCore.ts ReadableStream pull()):
    // MUST emit [text, turn_end] ONCE total, never 3 times!
    const pullEvents: WsEvent[] = [];
    const onTurnEnd = vi.fn();
    const relay1 = createStreamStoreRelay("s_pull_resume", {
      streamDb: db,
      afterId: 7,
      onTurnEnd,
    })({
      onEvent(ev) {
        pullEvents.push(ev);
        return true;
      },
    });
    await relay1.ready;
    relay1.resume?.();
    relay1.resume?.();
    expect(pullEvents.map((ev) => (ev as { kind?: string }).kind)).toEqual(["text", "turn_end"]);
    expect(onTurnEnd).toHaveBeenCalledTimes(1);
    expect(onTurnEnd).toHaveBeenCalledWith(12);

    // A newer snapshot (seq 15) IS emitted once on a subsequent resume(), then never duplicated.
    db.enqueueSnapshot({
      sessionId: "s_pull_resume",
      agentId: null,
      daemonEpoch: "boot-r6",
      lastSeq: 15,
      snapshotJson: JSON.stringify({
        text: "turn-3",
        events: [],
        wsEvents: [
          { type: "agent.update", sessionId: "s_pull_resume", kind: "text", data: { text: "turn-3", streamEventId: 15 } },
          { type: "agent.update", sessionId: "s_pull_resume", kind: "turn_end", data: { streamEventId: 15 } },
        ],
      }),
      updatedAt: 1_780_000_015_000,
    });
    db.flushNow();
    relay1.resume?.();
    relay1.resume?.();
    expect(pullEvents.map((ev) => ({
      kind: (ev as { kind?: string }).kind,
      seq: (ev as { data?: { streamEventId?: number } }).data?.streamEventId,
    }))).toEqual([
      { kind: "text", seq: 12 },
      { kind: "turn_end", seq: 12 },
      { kind: "text", seq: 15 },
      { kind: "turn_end", seq: 15 },
    ]);
    relay1.close();

    // 2. Backpressure right after accepted `text` on the same gap (text/turn_end share seq 15):
    // First pull accepts `text` and rejects `turn_end` -> next resume() delivers ONLY `turn_end`
    // (never re-emitting `text`) -> further resume() emits nothing!
    const bpEvents: WsEvent[] = [];
    let rejectNextTurnEnd = true;
    const bpTurnEnd = vi.fn();
    const relay2 = createStreamStoreRelay("s_pull_resume", {
      streamDb: db,
      afterId: 7,
      onTurnEnd: bpTurnEnd,
    })({
      onEvent(ev) {
        if ((ev as { kind?: string }).kind === "turn_end" && rejectNextTurnEnd) {
          rejectNextTurnEnd = false;
          return false;
        }
        bpEvents.push(ev);
        return true;
      },
    });
    await relay2.ready;
    expect(bpEvents.map((ev) => (ev as { kind?: string }).kind)).toEqual(["text"]);
    expect(bpTurnEnd).not.toHaveBeenCalled();

    relay2.resume?.();
    expect(bpEvents.map((ev) => (ev as { kind?: string }).kind)).toEqual(["text", "turn_end"]);
    expect(bpTurnEnd).toHaveBeenCalledTimes(1);

    relay2.resume?.();
    relay2.resume?.();
    expect(bpEvents.map((ev) => (ev as { kind?: string }).kind)).toEqual(["text", "turn_end"]);
    relay2.close();
    db.close();
  });
});
