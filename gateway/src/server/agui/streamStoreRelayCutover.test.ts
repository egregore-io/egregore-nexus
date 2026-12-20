import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";

import { removeTempPath } from "../../test/removeTempPath";
import { GatewayStreamDb } from "../store/streamDb";
import type { FanoutSubscriber, SessionFanoutFrame, SessionFanoutHub } from "../stream/sessionFanout";
import {
  loadAgentSessionSnapshot,
  materializedCursorForStreamAfter,
} from "./agentSessionProjection";
import {
  createStoreBackedAgentSessionRelay,
  observeRawStream,
} from "./streamStoreRelay";
import type { WsEvent } from "@shared/types";

describe("agui stream cutover (live raw SSE + stream.db snapshot/cursor recovery)", () => {
  const tempPaths: string[] = [];

  afterEach(async () => {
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
});
