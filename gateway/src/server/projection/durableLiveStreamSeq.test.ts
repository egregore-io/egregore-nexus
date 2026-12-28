// @vitest-environment node
import { EventEmitter } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createClient, type Client } from "@libsql/client";
import { afterEach, describe, expect, it } from "vitest";
import { Kind, Tier } from "@shared/types";
import { handleWs } from "../agui/ws.mjs";
import { createGatewayNowStore } from "../now/nowStore.mjs";
import { applyGatewayDurableTestSchema } from "../store/tests/durableTestSchema";
import {
  getDurableQueueMeta,
  insertDurableEvent,
} from "../store/repos/durableEvents";
import { GatewayProjectionService } from "./service";

class FakeSocket extends EventEmitter {
  readyState = 1;
  bufferedAmount = 0;
  sent: Array<Record<string, unknown>> = [];
  closed = false;

  send(data: string): void {
    this.sent.push(JSON.parse(data) as Record<string, unknown>);
  }

  close(): void {
    this.closed = true;
    this.readyState = 3;
    this.emit("close");
  }
}

async function waitFor(predicate: () => boolean, timeoutMs = 10_000): Promise<void> {
  const started = Date.now();
  while (!predicate()) {
    if (Date.now() - started > timeoutMs) {
      throw new Error(`waitFor timed out after ${timeoutMs}ms`);
    }
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
}

async function seedDurableSeqHead(db: Client, targetSeq: number): Promise<void> {
  await db.execute({
    sql: `INSERT INTO gateway_durable_events (
            seq, event_id, daemon_epoch, daemon_seq, topic, kind, occurred_at, payload_json, payload_bytes
          ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
    args: [
      targetSeq,
      `seed:head:${targetSeq}`,
      "d-old",
      targetSeq,
      "evt.message.accepted",
      "message.accepted",
      100,
      JSON.stringify({
        messageId: `m_seed_${targetSeq}`,
        scope: "thread",
        threadId: "t_room",
        fromAgentId: "u_alice",
        body: "historical seed",
      }),
      64,
    ],
  });
}

describe("durable live stream reads from store single source of truth", () => {
  const openDbs: Client[] = [];
  const openServices: GatewayProjectionService[] = [];
  const openHandles: Array<{ close: () => void }> = [];
  const tempDirs: string[] = [];

  afterEach(async () => {
    for (const handle of openHandles.splice(0)) {
      handle.close();
    }
    for (const service of openServices.splice(0)) {
      await service.close();
    }
    for (const db of openDbs.splice(0)) {
      db.close();
    }
    for (const dir of tempDirs.splice(0)) {
      await rm(dir, { recursive: true, force: true });
    }
  });

  async function createHarness(options?: {
    dbWrapper?: (db: Client) => Client;
    durableCatchupPageSize?: number;
  }) {
    const dir = await mkdtemp(join(tmpdir(), "gw-durable-seq-"));
    tempDirs.push(dir);
    const db = createClient({ url: `file:${join(dir, "durable.db")}` });
    openDbs.push(db);
    await applyGatewayDurableTestSchema(db);

    const nowStore = createGatewayNowStore();
    nowStore.setThreadMembers("t_room", ["u_alice"]);

    let emitFrame: (frame: Record<string, unknown>) => void = () => {
      throw new Error("subscribeProjections not started");
    };
    const acked: number[] = [];

    const service = new GatewayProjectionService(
      db,
      {
        ready: Promise.resolve(),
        close() {},
        subscribeProjections({ onFrame }) {
          emitFrame = onFrame as unknown as (frame: Record<string, unknown>) => void;
          return () => {};
        },
        ackProjection: async ({ throughSeq }) => {
          acked.push(throughSeq);
        },
      },
      undefined,
      { nowStore },
    );
    openServices.push(service);
    await service.start();

    const wsDb = options?.dbWrapper ? options.dbWrapper(db) : db;

    const attachSubscriber = (subOptions?: {
      caller?: {
        agentId: string;
        name: string;
        project: string;
        kind: Kind;
        tier: Tier;
      };
      resolveCaller?: () => Promise<{
        agentId: string;
        name: string;
        project: string;
        kind: Kind;
        tier: Tier;
      }>;
      durableCatchupPageSize?: number;
    }) => {
      const socket = new FakeSocket();
      const defaultCaller = {
        agentId: "u_alice",
        name: "alice",
        project: "default",
        kind: Kind.Human,
        tier: Tier.Agent,
      };
      const handle = handleWs(
        socket,
        new Request("http://localhost/ws", { headers: { authorization: "Bearer alice" } }),
        {
          canonicalDb: () => wsDb,
          nowStore,
          ...(subOptions?.resolveCaller
            ? { resolveCaller: subOptions.resolveCaller }
            : { caller: subOptions?.caller ?? defaultCaller }),
          durableCatchupPageSize: subOptions?.durableCatchupPageSize ?? options?.durableCatchupPageSize,
        },
      );
      openHandles.push(handle);
      return { socket, handle };
    };

    return {
      db,
      nowStore,
      service,
      acked,
      emitFrame: (frame: Record<string, unknown>) => emitFrame(frame),
      attachSubscriber,
    };
  }

  it("delivers live durable events when store seq is far ahead of daemon seq", async () => {
    const { db, acked, emitFrame, attachSubscriber } = await createHarness();
    await seedDurableSeqHead(db, 37_270);
    const meta = await getDurableQueueMeta(db);

    const { socket } = attachSubscriber();
    socket.emit(
      "message",
      Buffer.from(
        JSON.stringify({
          t: "subscribe",
          topic: "evt.message.accepted",
          streamEpoch: meta.durableEpoch,
          afterSeq: 37_270,
        }),
      ),
    );
    await waitFor(() => socket.sent.some((m) => m.t === "catchup.end"));

    emitFrame({
      t: "projection",
      event: {
        eventId: "msg:ahead_1",
        daemonEpoch: "d-restarted",
        seq: 1,
        occurredAt: 2000,
        kind: "message.accepted",
        version: 1,
        payload: {
          messageId: "m_ahead_1",
          scope: "thread",
          threadId: "t_room",
          fromAgentId: "u_alice",
          body: "live after long uptime",
        },
      },
    });
    emitFrame({
      t: "projection",
      event: {
        eventId: "msg:ahead_2",
        daemonEpoch: "d-restarted",
        seq: 2,
        occurredAt: 2001,
        kind: "message.accepted",
        version: 1,
        payload: {
          messageId: "m_ahead_2",
          scope: "thread",
          threadId: "t_room",
          fromAgentId: "u_alice",
          body: "second live event",
        },
      },
    });

    await waitFor(() => acked.includes(2));
    await waitFor(
      () =>
        socket.sent.filter((m) => m.t === "topic.event" && m.topic === "evt.message.accepted").length >= 2,
    );

    const events = socket.sent.filter((m) => m.t === "topic.event" && m.topic === "evt.message.accepted");
    expect(events.map((m) => m.seq)).toEqual([37_271, 37_272]);
    expect(events.map((m) => m.eventId)).toEqual(["msg:ahead_1", "msg:ahead_2"]);
    expect(events.every((m) => m.streamEpoch === meta.durableEpoch)).toBe(true);
    expect(socket.sent.filter((m) => m.t === "subscribe.gap")).toEqual([]);
  });

  it("delivers live events across a new daemon epoch without a false epoch_changed gap", async () => {
    const { db, acked, emitFrame, attachSubscriber } = await createHarness();
    const meta = await getDurableQueueMeta(db);

    emitFrame({
      t: "projection",
      event: {
        eventId: "msg:ep_1",
        daemonEpoch: "d-epoch-1",
        seq: 1,
        occurredAt: 3000,
        kind: "message.accepted",
        version: 1,
        payload: {
          messageId: "m_ep_1",
          scope: "thread",
          threadId: "t_room",
          fromAgentId: "u_alice",
          body: "first daemon epoch",
        },
      },
    });
    await waitFor(() => acked.includes(1));

    const { socket } = attachSubscriber();
    socket.emit(
      "message",
      Buffer.from(
        JSON.stringify({
          t: "subscribe",
          topic: "evt.message.accepted",
          streamEpoch: meta.durableEpoch,
          afterSeq: 0,
        }),
      ),
    );
    await waitFor(() => socket.sent.some((m) => m.t === "catchup.end"));

    emitFrame({
      t: "projection",
      event: {
        eventId: "msg:ep_2",
        daemonEpoch: "d-epoch-2",
        seq: 1,
        occurredAt: 3001,
        kind: "message.accepted",
        version: 1,
        payload: {
          messageId: "m_ep_2",
          scope: "thread",
          threadId: "t_room",
          fromAgentId: "u_alice",
          body: "second daemon epoch",
        },
      },
    });

    await waitFor(
      () =>
        socket.sent.some((m) => m.t === "topic.event" && m.eventId === "msg:ep_2"),
    );

    const events = socket.sent.filter((m) => m.t === "topic.event" && m.topic === "evt.message.accepted");
    expect(events.map((m) => m.eventId)).toEqual(["msg:ep_1", "msg:ep_2"]);
    expect(events.map((m) => m.seq)).toEqual([1, 2]);
    expect(events.every((m) => m.streamEpoch === meta.durableEpoch)).toBe(true);
    expect(socket.sent.filter((m) => m.t === "subscribe.gap")).toEqual([]);
  });

  it("delivers an event arriving during catch-up once and in order", async () => {
    let injectedDuringCatchup = false;
    let triggerMidCatchupEvent: (() => void) | undefined;

    const { db, acked, emitFrame, attachSubscriber } = await createHarness({
      dbWrapper: (inner) =>
        ({
          execute: async (arg: Parameters<Client["execute"]>[0]) => {
            const sql = typeof arg === "string" ? arg : (arg as { sql?: string }).sql ?? "";
            const res = await inner.execute(arg);
            if (
              !injectedDuringCatchup
              && sql.includes("FROM gateway_durable_events")
              && sql.includes("WHERE seq > ?")
            ) {
              injectedDuringCatchup = true;
              triggerMidCatchupEvent?.();
              await waitFor(() => acked.includes(1));
            }
            return res;
          },
        }) as unknown as Client,
    });

    const tx = await db.transaction("write");
    await insertDurableEvent(tx, {
      eventId: "msg:catchup_1",
      daemonEpoch: "d-catchup",
      seq: 1,
      kind: "message.accepted",
      occurredAt: 4000,
      payload: {
        messageId: "m_catchup_1",
        scope: "thread",
        threadId: "t_room",
        fromAgentId: "u_alice",
        body: "already stored before subscribe",
      },
    });
    await tx.commit();

    const meta = await getDurableQueueMeta(db);

    triggerMidCatchupEvent = () => {
      emitFrame({
        t: "projection",
        event: {
          eventId: "msg:catchup_2",
          daemonEpoch: "d-catchup",
          seq: 1,
          occurredAt: 4001,
          kind: "message.accepted",
          version: 1,
          payload: {
            messageId: "m_catchup_2",
            scope: "thread",
            threadId: "t_room",
            fromAgentId: "u_alice",
            body: "arrived during catch-up read",
          },
        },
      });
    };

    const { socket } = attachSubscriber();
    socket.emit(
      "message",
      Buffer.from(
        JSON.stringify({
          t: "subscribe",
          topic: "evt.message.accepted",
          streamEpoch: meta.durableEpoch,
          afterSeq: 0,
        }),
      ),
    );

    await waitFor(
      () =>
        socket.sent.some((m) => m.t === "topic.event" && m.eventId === "msg:catchup_2"),
    );

    emitFrame({
      t: "projection",
      event: {
        eventId: "msg:catchup_3",
        daemonEpoch: "d-catchup",
        seq: 2,
        occurredAt: 4002,
        kind: "message.accepted",
        version: 1,
        payload: {
          messageId: "m_catchup_3",
          scope: "thread",
          threadId: "t_room",
          fromAgentId: "u_alice",
          body: "arrived after catch-up",
        },
      },
    });
    await waitFor(
      () =>
        socket.sent.some((m) => m.t === "topic.event" && m.eventId === "msg:catchup_3"),
    );

    const events = socket.sent.filter((m) => m.t === "topic.event" && m.topic === "evt.message.accepted");
    expect(events.map((m) => m.eventId)).toEqual(["msg:catchup_1", "msg:catchup_2", "msg:catchup_3"]);
    expect(events.map((m) => m.seq)).toEqual([1, 2, 3]);
    expect(socket.sent.filter((m) => m.t === "subscribe.gap")).toEqual([]);
  });

  it("delivers the same event only once when replayed twice", async () => {
    const { db, acked, emitFrame, attachSubscriber } = await createHarness();
    await seedDurableSeqHead(db, 100);
    const meta = await getDurableQueueMeta(db);

    const { socket } = attachSubscriber();
    socket.emit(
      "message",
      Buffer.from(
        JSON.stringify({
          t: "subscribe",
          topic: "evt.message.accepted",
          streamEpoch: meta.durableEpoch,
          afterSeq: 100,
        }),
      ),
    );
    await waitFor(() => socket.sent.some((m) => m.t === "catchup.end"));

    const dupEvent = {
      eventId: "msg:dup_1",
      daemonEpoch: "d-dup-1",
      seq: 1,
      occurredAt: 5000,
      kind: "message.accepted" as const,
      version: 1 as const,
      payload: {
        messageId: "m_dup_1",
        scope: "thread",
        threadId: "t_room",
        fromAgentId: "u_alice",
        body: "only once",
      },
    };

    emitFrame({ t: "projection", event: dupEvent });
    await waitFor(() => acked.includes(1));
    await waitFor(() => socket.sent.some((m) => m.t === "topic.event" && m.eventId === "msg:dup_1"));

    // Same-epoch duplicate
    emitFrame({ t: "projection", event: dupEvent });
    // Cross-epoch replay with same eventId
    emitFrame({
      t: "projection",
      event: { ...dupEvent, daemonEpoch: "d-dup-2", seq: 1 },
    });
    // Next distinct event to prove stream is still healthy and flushed
    emitFrame({
      t: "projection",
      event: {
        eventId: "msg:dup_2",
        daemonEpoch: "d-dup-2",
        seq: 2,
        occurredAt: 5001,
        kind: "message.accepted",
        version: 1,
        payload: {
          messageId: "m_dup_2",
          scope: "thread",
          threadId: "t_room",
          fromAgentId: "u_alice",
          body: "after duplicate",
        },
      },
    });

    await waitFor(() => socket.sent.some((m) => m.t === "topic.event" && m.eventId === "msg:dup_2"));

    const events = socket.sent.filter((m) => m.t === "topic.event" && m.topic === "evt.message.accepted");
    expect(events.map((m) => m.eventId)).toEqual(["msg:dup_1", "msg:dup_2"]);
    expect(events.map((m) => m.seq)).toEqual([101, 102]);
    expect(socket.sent.filter((m) => m.t === "subscribe.gap")).toEqual([]);
  });

  it("delivers 500 events at once in order and once without concurrent reads per subscriber", async () => {
    let activePageReads = 0;
    let maxConcurrentPageReads = 0;

    const { db, acked, emitFrame, attachSubscriber } = await createHarness({
      durableCatchupPageSize: 100,
      dbWrapper: (inner) =>
        ({
          execute: async (arg: Parameters<Client["execute"]>[0]) => {
            const sql = typeof arg === "string" ? arg : (arg as { sql?: string }).sql ?? "";
            const isPageSelect = sql.includes("FROM gateway_durable_events") && sql.includes("WHERE seq > ?");
            if (isPageSelect) {
              activePageReads += 1;
              if (activePageReads > maxConcurrentPageReads) {
                maxConcurrentPageReads = activePageReads;
              }
            }
            try {
              return await inner.execute(arg);
            } finally {
              if (isPageSelect) activePageReads -= 1;
            }
          },
        }) as unknown as Client,
    });

    await seedDurableSeqHead(db, 1000);
    const meta = await getDurableQueueMeta(db);

    const { socket } = attachSubscriber();
    socket.emit(
      "message",
      Buffer.from(
        JSON.stringify({
          t: "subscribe",
          topic: "evt.message.accepted",
          streamEpoch: meta.durableEpoch,
          afterSeq: 1000,
        }),
      ),
    );
    await waitFor(() => socket.sent.some((m) => m.t === "catchup.end"));

    const total = 500;
    for (let i = 1; i <= total; i += 1) {
      emitFrame({
        t: "projection",
        event: {
          eventId: `msg:burst_${i}`,
          daemonEpoch: "d-burst",
          seq: i,
          occurredAt: 6000 + i,
          kind: "message.accepted",
          version: 1,
          payload: {
            messageId: `m_burst_${i}`,
            scope: "thread",
            threadId: "t_room",
            fromAgentId: "u_alice",
            body: `burst ${i}`,
          },
        },
      });
    }

    await waitFor(() => acked.includes(total), 15_000);
    await waitFor(
      () =>
        socket.sent.filter((m) => m.t === "topic.event" && m.topic === "evt.message.accepted").length >= total,
      15_000,
    );

    const events = socket.sent.filter((m) => m.t === "topic.event" && m.topic === "evt.message.accepted");
    expect(events).toHaveLength(total);
    expect(events.map((m) => m.seq)).toEqual(Array.from({ length: total }, (_, idx) => 1001 + idx));
    expect(events.map((m) => m.eventId)).toEqual(Array.from({ length: total }, (_, idx) => `msg:burst_${idx + 1}`));
    expect(maxConcurrentPageReads).toBe(1);
    expect(socket.sent.filter((m) => m.t === "subscribe.gap")).toEqual([]);
  }, 20_000);

  it("isolates a slow subscriber from fast subscribers and shares one page read across aligned subscribers", async () => {
    let pageReadCount = 0;

    const { db, nowStore, emitFrame, attachSubscriber } = await createHarness({
      dbWrapper: (inner) =>
        ({
          execute: async (arg: Parameters<Client["execute"]>[0]) => {
            const sql = typeof arg === "string" ? arg : (arg as { sql?: string }).sql ?? "";
            if (sql.includes("FROM gateway_durable_events") && sql.includes("WHERE seq > ?")) {
              pageReadCount += 1;
            }
            return inner.execute(arg);
          },
        }) as unknown as Client,
    });

    const meta = await getDurableQueueMeta(db);

    const aliceCaller = {
      agentId: "u_alice",
      name: "alice",
      project: "default",
      kind: Kind.Human,
      tier: Tier.Agent,
    };

    let slowBlocked = false;
    let releaseSlow!: () => void;
    const slowGate = new Promise<void>((resolve) => {
      releaseSlow = resolve;
    });
    let slowResolveCalls = 0;

    const { socket: fastA } = attachSubscriber({ caller: aliceCaller });
    const { socket: fastB } = attachSubscriber({ caller: aliceCaller });
    const { socket: slow } = attachSubscriber({
      resolveCaller: async () => {
        slowResolveCalls += 1;
        if (slowResolveCalls >= 2) {
          slowBlocked = true;
          await slowGate;
        }
        return aliceCaller;
      },
    });

    for (const sock of [fastA, fastB, slow]) {
      sock.emit(
        "message",
        Buffer.from(
          JSON.stringify({
            t: "subscribe",
            topic: "evt.message.accepted",
            streamEpoch: meta.durableEpoch,
            afterSeq: 0,
          }),
        ),
      );
    }

    await waitFor(
      () =>
        fastA.sent.some((m) => m.t === "catchup.end")
        && fastB.sent.some((m) => m.t === "catchup.end")
        && slow.sent.some((m) => m.t === "catchup.end"),
    );

    // Force slow subscriber to re-resolve caller on the next event so it hits slowGate.
    nowStore.bumpAuthRevision("slow_subscriber_test");
    const pageReadsBeforeLive = pageReadCount;

    emitFrame({
      t: "projection",
      event: {
        eventId: "msg:iso_1",
        daemonEpoch: "d-iso",
        seq: 1,
        occurredAt: 7000,
        kind: "message.accepted",
        version: 1,
        payload: {
          messageId: "m_iso_1",
          scope: "thread",
          threadId: "t_room",
          fromAgentId: "u_alice",
          body: "first isolated event",
        },
      },
    });

    // Both fast subscribers receive msg:iso_1 while slow is still blocked on slowGate.
    await waitFor(
      () =>
        fastA.sent.some((m) => m.t === "topic.event" && m.eventId === "msg:iso_1")
        && fastB.sent.some((m) => m.t === "topic.event" && m.eventId === "msg:iso_1")
        && slowBlocked,
    );
    expect(slow.sent.some((m) => m.t === "topic.event" && m.eventId === "msg:iso_1")).toBe(false);

    // Three aligned subscribers at afterSeq=0 shared ONE page read for msg:iso_1.
    expect(pageReadCount - pageReadsBeforeLive).toBe(1);

    // Emit a second live event while slow is STILL blocked.
    const pageReadsBeforeSecond = pageReadCount;
    emitFrame({
      t: "projection",
      event: {
        eventId: "msg:iso_2",
        daemonEpoch: "d-iso",
        seq: 2,
        occurredAt: 7001,
        kind: "message.accepted",
        version: 1,
        payload: {
          messageId: "m_iso_2",
          scope: "thread",
          threadId: "t_room",
          fromAgentId: "u_alice",
          body: "second isolated event",
        },
      },
    });

    await waitFor(
      () =>
        fastA.sent.some((m) => m.t === "topic.event" && m.eventId === "msg:iso_2")
        && fastB.sent.some((m) => m.t === "topic.event" && m.eventId === "msg:iso_2"),
    );
    // Two aligned fast subscribers at afterSeq=1 shared ONE page read for msg:iso_2.
    expect(pageReadCount - pageReadsBeforeSecond).toBe(1);
    expect(slow.sent.some((m) => m.t === "topic.event")).toBe(false);

    // Release slow subscriber — it delivers msg:iso_1 and then reads msg:iso_2 in order.
    releaseSlow();
    await waitFor(
      () =>
        slow.sent.filter((m) => m.t === "topic.event" && m.topic === "evt.message.accepted").length >= 2,
    );

    for (const sock of [fastA, fastB, slow]) {
      const events = sock.sent.filter((m) => m.t === "topic.event" && m.topic === "evt.message.accepted");
      expect(events.map((m) => m.eventId)).toEqual(["msg:iso_1", "msg:iso_2"]);
      expect(events.map((m) => m.seq)).toEqual([1, 2]);
    }
  });

  it("does not coalesce a new subscriber onto an in-flight pre-commit page read after a topic wakeup", async () => {
    let firstPageSelectStarted!: () => void;
    const firstPageSelectStartedPromise = new Promise<void>((resolve) => {
      firstPageSelectStarted = resolve;
    });
    let releaseFirstPageSelect!: () => void;
    const firstPageSelectGate = new Promise<void>((resolve) => {
      releaseFirstPageSelect = resolve;
    });
    let pageSelectCount = 0;

    const { db, acked, emitFrame, attachSubscriber } = await createHarness({
      dbWrapper: (inner) =>
        ({
          execute: async (arg: Parameters<Client["execute"]>[0]) => {
            const sql = typeof arg === "string" ? arg : (arg as { sql?: string }).sql ?? "";
            if (sql.includes("FROM gateway_durable_events") && sql.includes("WHERE seq > ?")) {
              pageSelectCount += 1;
              if (pageSelectCount === 1) {
                const res = await inner.execute(arg);
                firstPageSelectStarted();
                await firstPageSelectGate;
                return res;
              }
            }
            return inner.execute(arg);
          },
        }) as unknown as Client,
    });

    const meta = await getDurableQueueMeta(db);

    // Subscriber A starts catching up at afterSeq=0; its pre-commit SELECT pauses on the gate.
    const { socket: subA } = attachSubscriber();
    subA.emit(
      "message",
      Buffer.from(
        JSON.stringify({
          t: "subscribe",
          topic: "evt.message.accepted",
          streamEpoch: meta.durableEpoch,
          afterSeq: 0,
        }),
      ),
    );
    await firstPageSelectStartedPromise;

    // While A's pre-commit read is still in flight, commit a new event (bumping topic generation).
    emitFrame({
      t: "projection",
      event: {
        eventId: "msg:gen_1",
        daemonEpoch: "d-gen",
        seq: 1,
        occurredAt: 8000,
        kind: "message.accepted",
        version: 1,
        payload: {
          messageId: "m_gen_1",
          scope: "thread",
          threadId: "t_room",
          fromAgentId: "u_alice",
          body: "committed during A's pre-commit read",
        },
      },
    });
    await waitFor(() => acked.includes(1));

    // Subscriber B subscribes at afterSeq=0 while A's pre-commit read is STILL blocked.
    // Because the topic generation bumped, B must NOT coalesce onto A's stale pre-commit read;
    // B must receive msg:gen_1 immediately without waiting for A or another wakeup.
    const { socket: subB } = attachSubscriber();
    subB.emit(
      "message",
      Buffer.from(
        JSON.stringify({
          t: "subscribe",
          topic: "evt.message.accepted",
          streamEpoch: meta.durableEpoch,
          afterSeq: 0,
        }),
      ),
    );
    await waitFor(
      () =>
        subB.sent.some((m) => m.t === "topic.event" && m.eventId === "msg:gen_1")
        && subB.sent.some((m) => m.t === "catchup.end"),
    );

    // Release A's pre-commit read — A's coalesced follow-up read also delivers msg:gen_1 cleanly.
    releaseFirstPageSelect();
    await waitFor(
      () => subA.sent.some((m) => m.t === "topic.event" && m.eventId === "msg:gen_1"),
    );

    for (const sock of [subA, subB]) {
      const events = sock.sent.filter((m) => m.t === "topic.event" && m.topic === "evt.message.accepted");
      expect(events.map((m) => m.eventId)).toEqual(["msg:gen_1"]);
      expect(events.map((m) => m.seq)).toEqual([1]);
    }
  });
});
