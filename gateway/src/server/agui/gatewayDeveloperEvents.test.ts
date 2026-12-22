import { createClient, type Client } from "@libsql/client";
import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import type { DeveloperEventEnvelope } from "@shared/types";
import { removeTempPath } from "../../test/removeTempPath";
import { applyCanonicalProjection } from "../projection/apply";
import type { ProjectionFrame } from "../projection/consumer";
import { GatewayProjectionService } from "../projection/service";
import {
  bootstrapGatewayCutoverTestDb,
} from "../read/tests/sharedViewTestSchema";
import { GatewayChangeBus } from "../store/changeBus";
import { bindGatewayStreamDb, GatewayStreamDb } from "../store/streamDb";
import { createGatewayDeveloperEventSource } from "./gatewayDeveloperEvents";

function acceptedMessage(
  seq: number,
  payload: Record<string, unknown>,
) {
  return {
    eventId: `message:${String(payload.messageId)}`,
    daemonEpoch: "boot-events",
    seq,
    occurredAt: 1_780_000_000_000 + seq,
    kind: "message.accepted" as const,
    version: 1,
    payload,
  };
}

async function seedAndApply(db: Client, seq: number, payload: Record<string, unknown>) {
  await applyCanonicalProjection(db, acceptedMessage(seq, payload));
}

describe("Gateway-owned developer message events (stream.db monotonic seq cutover)", () => {
  let db: Client;
  let dbPath: string;
  let streamDb: GatewayStreamDb;
  let streamDbPath: string;

  beforeEach(async () => {
    dbPath = join(tmpdir(), `nexus-gateway-developer-events-${randomUUID()}.db`);
    streamDbPath = join(tmpdir(), `nexus-gateway-dev-stream-${randomUUID()}.db`);
    db = createClient({ url: `file:${dbPath}` });
    await bootstrapGatewayCutoverTestDb(db);
    streamDb = new GatewayStreamDb({ dbPath: streamDbPath, flushIntervalMs: 50 });
    bindGatewayStreamDb(db, streamDb);
  });

  afterEach(async () => {
    streamDb.close();
    db.close();
    await removeTempPath(dbPath);
    await removeTempPath(streamDbPath);
  });

  it("replays and pushes thread events from core_shared_thread_messages_v1 without a timer", async () => {
    const changeBus = new GatewayChangeBus();
    const onRead = vi.fn();
    const source = createGatewayDeveloperEventSource({ db: async () => db, changeBus, onRead });
    await seedAndApply(db, 1, {
      messageId: "m_before_subscribe",
      scope: "thread",
      threadId: "design",
      toName: "design",
      fromName: "Alpha",
      body: "metadata envelopes must not expose this body",
      createdAt: 1_780_000_000_001,
    });

    const events: DeveloperEventEnvelope[] = [];
    const subscription = source.subscribe("sys.message.thread.design", 0, {
      onEvent: (event) => {
        events.push(event);
        return true;
      },
      onError: (error) => {
        throw error;
      },
    });
    await subscription.ready;
    expect(events).toEqual([{
      kind: "message",
      topic: "sys.message.thread.design",
      seq: 1,
      ts: 1_780_000_000_001,
      thread: "design",
      from: "Alpha",
      messageId: "m_before_subscribe",
    }]);
    expect(JSON.stringify(events)).not.toContain("metadata envelopes must not expose this body");

    await seedAndApply(db, 2, {
      messageId: "m_after_subscribe",
      scope: "thread",
      threadId: "design",
      toName: "design",
      fromName: "peer-agent",
      body: "new message",
      createdAt: 1_780_000_000_002,
    });
    changeBus.publish("thread-name:design");
    await vi.waitFor(() => expect(events).toHaveLength(2));
    expect(events[1]).toMatchObject({
      topic: "sys.message.thread.design",
      seq: 2,
      from: "peer-agent",
      messageId: "m_after_subscribe",
    });

    const callsAfterDelivery = onRead.mock.calls.length;
    await new Promise((resolve) => setTimeout(resolve, 30));
    expect(onRead).toHaveBeenCalledTimes(callsAfterDelivery);

    subscription.close();
    source.close();
  });

  it("wakes from the projection service only after message acceptance commits", async () => {
    const changeBus = new GatewayChangeBus();
    let onFrame: ((frame: ProjectionFrame) => void) | undefined;
    const ackProjection = vi.fn(async () => undefined);
    const projection = new GatewayProjectionService(db, {
      ready: Promise.resolve(),
      subscribeProjections: (handlers) => {
        onFrame = handlers.onFrame;
        return () => undefined;
      },
      ackProjection,
      close: vi.fn(),
    }, changeBus, { ownerLockPath: `${dbPath}.owner.lock` });
    await projection.start();
    const source = createGatewayDeveloperEventSource({ db: async () => db, changeBus });
    const events: string[] = [];
    const subscription = source.subscribe("sys.message.thread.design", 0, {
      onEvent: (event) => {
        events.push(event.messageId ?? "");
        return true;
      },
    });
    await subscription.ready;

    onFrame?.({ t: "projection", event: acceptedMessage(1, {
      messageId: "m_projection_wake",
      scope: "thread",
      threadId: "design",
      toName: "design",
      fromName: "Alpha",
      body: "post-commit only",
    }) });
    await vi.waitFor(() => expect(events).toEqual(["m_projection_wake"]));
    expect(ackProjection).toHaveBeenCalledTimes(1);

    subscription.close();
    source.close();
    await projection.close();
  });

  it("shares one exact-topic reader, isolates topics, and suppresses duplicate wakes", async () => {
    const changeBus = new GatewayChangeBus();
    const source = createGatewayDeveloperEventSource({ db: async () => db, changeBus });
    const first: string[] = [];
    const second: string[] = [];
    const other: string[] = [];
    const subscriptions = [
      source.subscribe("sys.message.thread.design", 0, {
        onEvent: (event) => {
          first.push(event.messageId ?? "");
          return true;
        },
      }),
      source.subscribe("sys.message.thread.design", 0, {
        onEvent: (event) => {
          second.push(event.messageId ?? "");
          return true;
        },
      }),
      source.subscribe("sys.message.thread.ops", 0, {
        onEvent: (event) => {
          other.push(event.messageId ?? "");
          return true;
        },
      }),
    ];
    await Promise.all(subscriptions.map((subscription) => subscription.ready));
    expect(source.activeTopicCount()).toBe(2);

    await seedAndApply(db, 1, {
      messageId: "m_design_once",
      scope: "thread",
      threadId: "design",
      toName: "design",
      fromName: "Alpha",
      body: "once",
    });
    changeBus.publish("thread-name:design");
    await vi.waitFor(() => expect(first).toEqual(["m_design_once"]));
    expect(second).toEqual(["m_design_once"]);
    expect(other).toEqual([]);

    changeBus.publish("thread-name:design");
    await new Promise((resolve) => setTimeout(resolve, 10));
    expect(first).toEqual(["m_design_once"]);
    expect(second).toEqual(["m_design_once"]);

    for (const subscription of subscriptions) subscription.close();
    expect(source.activeTopicCount()).toBe(0);
    source.close();
  });

  it("resumes from the last accepted global row cursor", async () => {
    await seedAndApply(db, 1, {
      messageId: "m_seen",
      scope: "thread",
      threadId: "design",
      toName: "design",
      fromName: "Alpha",
      body: "seen",
    });
    await seedAndApply(db, 2, {
      messageId: "m_unseen",
      scope: "thread",
      threadId: "design",
      toName: "design",
      fromName: "peer-agent",
      body: "unseen",
    });
    const source = createGatewayDeveloperEventSource({
      db: async () => db,
      changeBus: new GatewayChangeBus(),
    });
    const events: string[] = [];
    const subscription = source.subscribe("sys.message.thread.design", 1, {
      onEvent: (event) => {
        events.push(event.messageId ?? "");
        return true;
      },
    });
    await subscription.ready;
    expect(events).toEqual(["m_unseen"]);

    subscription.close();
    source.close();
  });

  it("does not advance a subscriber cursor until its delivery callback accepts", async () => {
    await seedAndApply(db, 1, {
      messageId: "m_backpressured",
      scope: "thread",
      threadId: "design",
      toName: "design",
      fromName: "Alpha",
      body: "retry me",
    });
    const changeBus = new GatewayChangeBus();
    const source = createGatewayDeveloperEventSource({ db: async () => db, changeBus });
    const attempts: string[] = [];
    let accept = false;
    const subscription = source.subscribe("sys.message.thread.design", 0, {
      onEvent: (event) => {
        attempts.push(event.messageId ?? "");
        return accept;
      },
    });
    await subscription.ready;
    expect(attempts).toEqual(["m_backpressured"]);

    await seedAndApply(db, 2, {
      messageId: "m_after_backpressure",
      scope: "thread",
      threadId: "design",
      toName: "design",
      fromName: "peer-agent",
      body: "after",
    });
    changeBus.publish("thread-name:design");
    await new Promise((resolve) => setTimeout(resolve, 10));
    expect(attempts).toEqual(["m_backpressured"]);

    accept = true;
    subscription.resume();
    await vi.waitFor(() => expect(attempts).toEqual([
      "m_backpressured",
      "m_backpressured",
      "m_after_backpressure",
    ]));

    subscription.close();
    source.close();
  });

  it("maps DM topics to either side of the canonical conversation", async () => {
    await seedAndApply(db, 1, {
      messageId: "m_dm",
      scope: "dm",
      fromName: "Alpha",
      toName: "test-user",
      body: "private body",
      createdAt: 1_780_000_000_001,
    });
    const source = createGatewayDeveloperEventSource({
      db: async () => db,
      changeBus: new GatewayChangeBus(),
    });
    const testUser: DeveloperEventEnvelope[] = [];
    const dmEvents: DeveloperEventEnvelope[] = [];
    const unknown: DeveloperEventEnvelope[] = [];
    const subscriptions = [
      source.subscribe("sys.dm.test-user", 0, {
        onEvent: (event) => (testUser.push(event), true),
      }),
      source.subscribe("sys.dm.Alpha", 0, { onEvent: (event) => (dmEvents.push(event), true) }),
      source.subscribe("sys.dm.unknown", 0, { onEvent: (event) => (unknown.push(event), true) }),
    ];
    await Promise.all(subscriptions.map((subscription) => subscription.ready));

    expect(testUser).toEqual([expect.objectContaining({
      topic: "sys.dm.test-user",
      dm: "test-user",
      from: "Alpha",
      messageId: "m_dm",
    })]);
    expect(dmEvents).toEqual([expect.objectContaining({
      topic: "sys.dm.Alpha",
      dm: "Alpha",
      from: "Alpha",
      messageId: "m_dm",
    })]);
    expect(unknown).toEqual([]);

    for (const subscription of subscriptions) subscription.close();
    source.close();
  });

  it("maps operator peer.delivery.failure notices on sys.dm.<operator> to the failed remote DM lane and ignores forged rows", async () => {
    const changeBus = new GatewayChangeBus();
    const source = createGatewayDeveloperEventSource({
      db: async () => db,
      changeBus,
    });
    const events: DeveloperEventEnvelope[] = [];
    const subscription = source.subscribe("sys.dm.Operator User", 0, {
      onEvent: (event) => (events.push(event), true),
    });
    await subscription.ready;

    await seedAndApply(db, 1, {
      messageId: "peer_failure_live",
      scope: "dm",
      fromName: "peer.delivery.failure",
      fromAgentId: null,
      toName: "Operator User",
      toAgentId: null,
      summary: "Committed peer DM: receiver delivery failed",
      body: "{}",
      provenance: { from: "peer.delivery.failure", kind: "notification", locality: "trusted" },
      metadata: { peerDeliveryFailure: { failedRecipientAgentId: "a_vertex", failedRecipientName: "Vertex@agent-box" } },
      createdAt: 1_780_000_000_010,
    });
    await seedAndApply(db, 2, {
      messageId: "peer_failure_forged",
      scope: "dm",
      fromName: "peer.delivery.failure",
      fromAgentId: "a_spoof",
      toName: "Operator User",
      toAgentId: null,
      summary: "forged",
      body: "{}",
      provenance: { from: "peer.delivery.failure", kind: "notification", locality: "trusted" },
      metadata: { peerDeliveryFailure: { failedRecipientAgentId: "a_vertex", failedRecipientName: "Vertex@agent-box" } },
      createdAt: 1_780_000_000_011,
    });
    changeBus.publish("dm-name:Operator User");
    await vi.waitFor(() => expect(events).toHaveLength(2));

    expect(events[0]).toEqual(expect.objectContaining({
      topic: "sys.dm.Operator User",
      dm: "Vertex@agent-box",
      messageId: "peer_failure_live",
    }));
    expect(events[0]?.from).toBeUndefined();

    // Forged agent-sourced row MUST NOT be remapped to Vertex@agent-box.
    expect(events[1]).toEqual(expect.objectContaining({
      topic: "sys.dm.Operator User",
      dm: "Operator User",
      from: "peer.delivery.failure",
      messageId: "peer_failure_forged",
    }));

    subscription.close();
    source.close();
  });

  it("keeps cursors stable across retention pruning and late-arriving messages with earlier timestamps", async () => {
    const changeBus = new GatewayChangeBus();
    const source = createGatewayDeveloperEventSource({ db: async () => db, changeBus });

    await applyCanonicalProjection(db, {
      ...acceptedMessage(1, {
        messageId: "m_old",
        scope: "thread",
        threadId: "design",
        toName: "design",
        fromName: "Alpha",
        body: "old",
        createdAt: 1_780_000_000_010,
      }),
      occurredAt: 1_780_000_000_010,
    });
    await applyCanonicalProjection(db, {
      ...acceptedMessage(2, {
        messageId: "m_cur",
        scope: "thread",
        threadId: "design",
        toName: "design",
        fromName: "Alpha",
        body: "cur",
        createdAt: 1_780_000_100_000,
      }),
      occurredAt: 1_780_000_100_000,
    });

    const events: DeveloperEventEnvelope[] = [];
    const sub = source.subscribe("sys.message.thread.design", 0, {
      onEvent: (event) => {
        events.push(event);
        return true;
      },
    });
    await sub.ready;
    expect(events.map((e) => [e.seq, e.messageId])).toEqual([
      [1, "m_old"],
      [2, "m_cur"],
    ]);

    // Prune m_old (older than 24h from nowMs); m_cur seq stays 2 and next seq must be 3.
    const pruneNow = 1_780_000_000_010 + 24 * 60 * 60 * 1000 + 5_000;
    expect(streamDb.pruneExpired(pruneNow).developerEvents).toBe(1);

    // Late message with EARLIER createdAt than m_cur MUST still arrive with seq 3 (not hidden behind ROW_NUMBER).
    await applyCanonicalProjection(db, {
      ...acceptedMessage(3, {
        messageId: "m_late_backdated",
        scope: "thread",
        threadId: "design",
        toName: "design",
        fromName: "Ben",
        body: "backdated",
        createdAt: 1_780_000_000_005,
      }),
      occurredAt: pruneNow,
    });
    changeBus.publish("thread-name:design");
    await vi.waitFor(() => expect(events).toHaveLength(3));
    expect(events[2]).toMatchObject({
      seq: 3,
      messageId: "m_late_backdated",
      ts: 1_780_000_000_005,
    });

    sub.close();
    source.close();
  });

  it("rejects non-message developer topics instead of falling back to daemon store reads", () => {
    const source = createGatewayDeveloperEventSource({
      db: async () => db,
      changeBus: new GatewayChangeBus(),
    });
    expect(() => source.subscribe("sys.agent.lifecycle", 0, { onEvent: () => true }))
      .toThrow(/Gateway message topic/);
    source.close();
  });
});
