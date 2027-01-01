// @vitest-environment node
import { afterEach, describe, it, expect, vi } from "vitest";

import { createClient } from "@libsql/client";
import { seedDb } from "@drizzle/fixtures/seedDb";
import type { ReadDb } from "@drizzle/client";
import { GatewayChangeBus } from "@server/store/changeBus";
import {
  bindLocalMessagesPageReader,
  type LocalMessageIpcRow,
} from "@server/read/canonical";
import {
  canonicalMessagesForTargetAfter,
  canonicalMessagesForTargetAfterWithCursor,
  createReadViewMessagePostRegistry,
  messagesForTargetAfter,
  type MessagePostMessage,
} from "@server/messagePost/readView";

afterEach(() => {
  vi.useRealTimers();
});

async function insertThreadMessage(
  db: ReadDb,
  args: {
    id: string;
    thread: string;
    body: string;
    createdAt: number;
  },
): Promise<number> {
  await db.$client.execute({
    sql:
      "INSERT INTO messages " +
      "(message_id, from_name, kind, to_name, thread_id, body, project, created_at) " +
      "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
    args: [
      args.id,
      "ben",
      "thread",
      args.thread,
      `t_${args.thread}`,
      args.body,
      "nexus",
      args.createdAt,
    ],
  });
  const row = await db.$client.execute({
    sql: "SELECT rowid FROM messages WHERE message_id = ?",
    args: [args.id],
  });
  return Number((row.rows[0] as unknown as { rowid: number }).rowid);
}

describe("Message Post read-view tail cursor", () => {
  it("uses agentId rather than mismatched display metadata for a DM tail", async () => {
    const db = await seedDb();
    await db.$client.execute({
      sql:
        "INSERT INTO messages " +
        "(message_id, from_name, from_agent_id, kind, to_name, to_agent_id, body, project, created_at) " +
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?), (?, ?, ?, ?, ?, ?, ?, ?, ?)",
      args: [
        "m_right", "renamed", "a_ben", "dm", "operator", null, "right", "nexus", 100,
        "m_wrong", "stale-ben", "a_other", "dm", "operator", null, "wrong", "nexus", 101,
      ],
    });

    const rows = await messagesForTargetAfter(
      db,
      { verb: "dm", name: "stale-ben", agentId: "a_ben" },
      { after: 0, project: "nexus", selfName: "operator" },
    );

    expect(rows.map((row) => row.id)).toEqual(["m_right"]);
  });

  it("treats project as metadata rather than a DM transport boundary", async () => {
    const db = await seedDb();
    await db.$client.execute({
      sql:
        "INSERT INTO messages " +
        "(message_id, from_name, kind, to_name, body, project, created_at) " +
        "VALUES (?, ?, ?, ?, ?, ?, ?)",
      args: ["m_cross_metadata", "ben", "dm", "operator", "arrives", "old-label", 100],
    });

    const rows = await messagesForTargetAfter(
      db,
      { verb: "dm", name: "ben" },
      { after: 0, project: "new-label", selfName: "operator" },
    );

    expect(rows.map((row) => row.id)).toEqual(["m_cross_metadata"]);
  });

  it("resumes within the same millisecond using rowid as the tie-breaker", async () => {
    const db = await seedDb();
    const createdAt = 1_782_976_900_000;
    const firstRowid = await insertThreadMessage(db, {
      id: "m_ws3_same_ms_first",
      thread: "ws3-cursor",
      body: "first same-ms row",
      createdAt,
    });
    const secondRowid = await insertThreadMessage(db, {
      id: "m_ws3_same_ms_second",
      thread: "ws3-cursor",
      body: "second same-ms row",
      createdAt,
    });
    await insertThreadMessage(db, {
      id: "m_ws3_later",
      thread: "ws3-cursor",
      body: "later row",
      createdAt: createdAt + 1,
    });

    const rows = await messagesForTargetAfter(
      db,
      { verb: "post", thread: "ws3-cursor" },
      { after: createdAt, afterRowid: firstRowid },
    );

    expect(rows.map((row) => row.id)).toEqual(["m_ws3_same_ms_second", "m_ws3_later"]);
    expect(rows[0]?.cursor).toEqual({ createdAt, rowid: secondRowid });
  });

  it("keeps legacy timestamp-only cursor semantics for older clients", async () => {
    const db = await seedDb();
    const createdAt = 1_782_976_910_000;
    await insertThreadMessage(db, {
      id: "m_ws3_legacy_same_ms",
      thread: "ws3-legacy-cursor",
      body: "same-ms row",
      createdAt,
    });
    await insertThreadMessage(db, {
      id: "m_ws3_legacy_later",
      thread: "ws3-legacy-cursor",
      body: "later row",
      createdAt: createdAt + 1,
    });

    const rows = await messagesForTargetAfter(
      db,
      { verb: "post", thread: "ws3-legacy-cursor" },
      { after: createdAt },
    );

    expect(rows.map((row) => row.id)).toEqual(["m_ws3_legacy_later"]);
  });
});

describe("shared Message Post poller registry", () => {
  it("does not query on a periodic timer and re-reads only after post-commit invalidation", async () => {
    vi.useFakeTimers();
    const changeBus = new GatewayChangeBus();
    const fetchMessages = vi.fn(async () => [] as MessagePostMessage[]);
    const registry = createReadViewMessagePostRegistry({
      fetchMessages,
      changeBus,
      now: () => Date.now(),
    });
    const source = registry.createSource({
      target: { verb: "post", thread: "design" },
      onMessage: vi.fn(),
    });
    await source.ready;
    expect(fetchMessages).toHaveBeenCalledTimes(1);

    await vi.advanceTimersByTimeAsync(10_000);
    expect(fetchMessages).toHaveBeenCalledTimes(1);

    changeBus.publish("thread-name:design");
    await vi.waitFor(() => expect(fetchMessages).toHaveBeenCalledTimes(2));
    source.close();
  });

  it("uses one poll query for concurrent observers of one canonical target", async () => {
    const fetchMessages = vi.fn(async () => [] as MessagePostMessage[]);
    const registry = createReadViewMessagePostRegistry({ fetchMessages, now: () => 100 });
    const sources = Array.from({ length: 8 }, () => registry.createSource({
      target: { verb: "post", thread: "design" },
      project: "display-only",
      pollIntervalMs: 60_000,
      onMessage: vi.fn(),
    }));

    await Promise.all(sources.map((source) => source.ready));

    expect(fetchMessages).toHaveBeenCalledTimes(1);
    expect(fetchMessages).toHaveBeenCalledWith(
      { verb: "post", thread: "design" },
      expect.objectContaining({ after: 99, project: undefined }),
    );
    expect(registry.activePollerCount()).toBe(1);

    for (const source of sources) source.close();
    expect(registry.activePollerCount()).toBe(0);
  });

  it("keeps a paused subscriber cursor in place and resumes without affecting peers", async () => {
    vi.useFakeTimers();
    let calls = 0;
    const row = {
      id: "m_backpressure",
      from: "alpha",
      body: "bounded",
      scope: "thread",
      project: "metadata",
      provenance: "agent",
      createdAt: 101,
      cursor: { createdAt: 101, rowid: 9 },
    } as unknown as MessagePostMessage;
    const fetchMessages = vi.fn(async () => (++calls === 1 ? [row] : []));
    const registry = createReadViewMessagePostRegistry({ fetchMessages, now: () => 100 });
    const blocked = vi.fn(() => false);
    const peer = vi.fn(() => true);
    const first = registry.createSource({
      target: { verb: "post", thread: "design" },
      after: 99,
      pollIntervalMs: 1_000,
      onMessage: blocked,
    });
    const second = registry.createSource({
      target: { verb: "post", thread: "design" },
      after: 99,
      pollIntervalMs: 1_000,
      onMessage: peer,
    });
    await Promise.all([first.ready, second.ready]);

    expect(blocked).toHaveBeenCalledTimes(1);
    expect(peer).toHaveBeenCalledTimes(1);
    first.resume?.();
    await vi.runOnlyPendingTimersAsync();

    expect(registry.activePollerCount()).toBe(1);
    first.close();
    second.close();
  });

  it("emits heartbeats from the shared poll cadence", async () => {
    vi.useFakeTimers();
    const heartbeat = vi.fn();
    const registry = createReadViewMessagePostRegistry({
      fetchMessages: async () => [],
      now: () => Date.now(),
    });
    const source = registry.createSource({
      target: { verb: "post", thread: "design" },
      pollIntervalMs: 1_000,
      heartbeatIntervalMs: 2_000,
      onMessage: vi.fn(),
      onHeartbeat: heartbeat,
    });
    await source.ready;

    await vi.advanceTimersByTimeAsync(2_100);
    expect(heartbeat).toHaveBeenCalledTimes(1);
    source.close();
  });

  it("releases every poller after reconnect churn", async () => {
    const fetchMessages = vi.fn(async () => [] as MessagePostMessage[]);
    const registry = createReadViewMessagePostRegistry({ fetchMessages, now: () => 100 });

    for (let cycle = 0; cycle < 50; cycle++) {
      const sources = Array.from({ length: 12 }, () => registry.createSource({
        target: { verb: "post", thread: "design" },
        pollIntervalMs: 60_000,
        onMessage: vi.fn(),
      }));
      await Promise.all(sources.map((source) => source.ready));
      expect(registry.activePollerCount()).toBe(1);
      for (const source of sources) source.close();
      expect(registry.activePollerCount()).toBe(0);
    }

    expect(fetchMessages).toHaveBeenCalledTimes(50);
  });

  it("matches durable DM agentIds strictly and skips different agents reusing the same name", async () => {
    const db = createClient({ url: ":memory:" });
    const rows: LocalMessageIpcRow[] = [
      {
        messageId: "m_target",
        kind: "dm",
        fromName: "worker",
        fromAgentId: "a_target",
        toName: "Owner",
        toAgentId: "h_owner",
        threadId: null,
        topic: null,
        summary: null,
        body: "from target",
        provenanceJson: "{}",
        metadataJson: "{}",
        mentionJson: "[]",
        project: null,
        createdAt: 101,
      },
      {
        messageId: "m_reused_name",
        kind: "dm",
        fromName: "worker",
        fromAgentId: "a_other",
        toName: "Owner",
        toAgentId: "h_owner",
        threadId: null,
        topic: null,
        summary: null,
        body: "from different agent reusing name",
        provenanceJson: "{}",
        metadataJson: "{}",
        mentionJson: "[]",
        project: null,
        createdAt: 102,
      },
      {
        messageId: "m_legacy_null_id",
        kind: "dm",
        fromName: "worker",
        fromAgentId: null,
        toName: "Owner",
        toAgentId: "h_owner",
        threadId: null,
        topic: null,
        summary: null,
        body: "legacy row without agentId",
        provenanceJson: "{}",
        metadataJson: "{}",
        mentionJson: "[]",
        project: null,
        createdAt: 103,
      },
    ];
    bindLocalMessagesPageReader(db, async (params) => {
      const limit = params.limit ?? 50;
      return rows
        .filter((r) => {
          if (params.afterCreatedAt !== undefined) {
            if (r.createdAt < params.afterCreatedAt) return false;
            if (r.createdAt === params.afterCreatedAt && params.afterMessageId && r.messageId <= params.afterMessageId) {
              return false;
            }
          }
          return true;
        })
        .sort((a, b) => (a.createdAt - b.createdAt) || (a.messageId < b.messageId ? -1 : a.messageId > b.messageId ? 1 : 0))
        .slice(0, limit);
    });
    try {
      const result = await canonicalMessagesForTargetAfter(
        db,
        { verb: "dm", name: "worker", agentId: "a_target" },
        { after: 100, selfName: "Owner", selfAgentId: "h_owner", limit: 10 },
      );
      expect(result.map((m) => m.id)).toEqual(["m_target", "m_legacy_null_id"]);
    } finally {
      db.close();
    }
  });

  it("pages past a full page of rejected reused-name DM rows to deliver later valid replies", async () => {
    const db = createClient({ url: ":memory:" });
    const rows: LocalMessageIpcRow[] = [
      {
        messageId: "m_rej_1",
        kind: "dm",
        fromName: "worker",
        fromAgentId: "a_other",
        toName: "Owner",
        toAgentId: "h_owner",
        threadId: null,
        topic: null,
        summary: null,
        body: "wrong agent 1",
        provenanceJson: "{}",
        metadataJson: "{}",
        mentionJson: "[]",
        project: null,
        createdAt: 201,
      },
      {
        messageId: "m_rej_2",
        kind: "dm",
        fromName: "worker",
        fromAgentId: "a_other",
        toName: "Owner",
        toAgentId: "h_owner",
        threadId: null,
        topic: null,
        summary: null,
        body: "wrong agent 2",
        provenanceJson: "{}",
        metadataJson: "{}",
        mentionJson: "[]",
        project: null,
        createdAt: 202,
      },
      {
        messageId: "m_valid_after_full_page",
        kind: "dm",
        fromName: "worker",
        fromAgentId: "a_target",
        toName: "Owner",
        toAgentId: "h_owner",
        threadId: null,
        topic: null,
        summary: null,
        body: "valid reply on page two",
        provenanceJson: "{}",
        metadataJson: "{}",
        mentionJson: "[]",
        project: null,
        createdAt: 203,
      },
    ];
    let pageCalls = 0;
    bindLocalMessagesPageReader(db, async (params) => {
      pageCalls += 1;
      const limit = params.limit ?? 50;
      return rows
        .filter((r) => {
          if (params.afterCreatedAt !== undefined) {
            if (r.createdAt < params.afterCreatedAt) return false;
            if (r.createdAt === params.afterCreatedAt && params.afterMessageId && r.messageId <= params.afterMessageId) {
              return false;
            }
          }
          return true;
        })
        .sort((a, b) => (a.createdAt - b.createdAt) || (a.messageId < b.messageId ? -1 : a.messageId > b.messageId ? 1 : 0))
        .slice(0, limit);
    });
    try {
      const result = await canonicalMessagesForTargetAfter(
        db,
        { verb: "dm", name: "worker", agentId: "a_target" },
        { after: 200, selfName: "Owner", selfAgentId: "h_owner", limit: 2 },
      );
      expect(result.map((m) => m.id)).toEqual(["m_valid_after_full_page"]);
      expect(pageCalls).toBeGreaterThanOrEqual(2);
    } finally {
      db.close();
    }
  });

  it("returns nextCursor at the 200-page cap so the next poll reaches a valid DM just past it", async () => {
    const db = createClient({ url: ":memory:" });
    const rejectedCount = 200;
    const rows: LocalMessageIpcRow[] = [
      ...Array.from({ length: rejectedCount }, (_, i) => ({
        messageId: `m_rej_${String(i + 1).padStart(3, "0")}`,
        kind: "dm",
        fromName: "worker",
        fromAgentId: "a_other",
        toName: "Owner",
        toAgentId: "h_owner",
        threadId: null,
        topic: null,
        summary: null,
        body: `rejected ${i + 1}`,
        provenanceJson: "{}",
        metadataJson: "{}",
        mentionJson: "[]",
        project: null,
        createdAt: 1_000 + i,
      })),
      {
        messageId: "m_valid_past_cap",
        kind: "dm",
        fromName: "worker",
        fromAgentId: "a_target",
        toName: "Owner",
        toAgentId: "h_owner",
        threadId: null,
        topic: null,
        summary: null,
        body: "valid message right past the 200-page cap",
        provenanceJson: "{}",
        metadataJson: "{}",
        mentionJson: "[]",
        project: null,
        createdAt: 1_000 + rejectedCount,
      },
    ];
    bindLocalMessagesPageReader(db, async (params) => {
      const limit = params.limit ?? 50;
      return rows
        .filter((r) => {
          if (params.afterCreatedAt !== undefined) {
            if (r.createdAt < params.afterCreatedAt) return false;
            if (r.createdAt === params.afterCreatedAt && params.afterMessageId && r.messageId <= params.afterMessageId) {
              return false;
            }
          }
          return true;
        })
        .sort((a, b) => (a.createdAt - b.createdAt) || (a.messageId < b.messageId ? -1 : a.messageId > b.messageId ? 1 : 0))
        .slice(0, limit);
    });
    try {
      const first = await canonicalMessagesForTargetAfterWithCursor(
        db,
        { verb: "dm", name: "worker", agentId: "a_target" },
        { after: 999, selfName: "Owner", selfAgentId: "h_owner", limit: 1 },
      );
      expect(first.messages).toEqual([]);
      expect(first.nextCursor).toEqual({
        createdAt: 1_000 + rejectedCount - 1,
        rowid: 0,
        messageId: "m_rej_200",
      });

      const second = await canonicalMessagesForTargetAfterWithCursor(
        db,
        { verb: "dm", name: "worker", agentId: "a_target" },
        {
          after: first.nextCursor!.createdAt,
          afterMessageId: first.nextCursor!.messageId,
          selfName: "Owner",
          selfAgentId: "h_owner",
          limit: 1,
        },
      );
      expect(second.messages.map((m) => m.id)).toEqual(["m_valid_past_cap"]);
      expect(second.nextCursor).toBeUndefined();

      // Verify the poller registry continues automatically past the 200-page cap on a single wake.
      const onMessage = vi.fn();
      const changeBus = new GatewayChangeBus();
      const registry = createReadViewMessagePostRegistry({
        changeBus,
        fetchMessages: (target, opts) => canonicalMessagesForTargetAfterWithCursor(db, target, { ...opts, limit: 1 }),
      });
      const source = registry.createSource({
        target: { verb: "dm", name: "worker", agentId: "a_target" },
        after: 999,
        selfName: "Owner",
        selfAgentId: "h_owner",
        pollIntervalMs: 60_000,
        onMessage,
      });
      try {
        await source.ready;
        await vi.waitFor(() =>
          expect(onMessage).toHaveBeenCalledExactlyOnceWith(expect.objectContaining({ id: "m_valid_past_cap" })),
        );
      } finally {
        source.close();
        registry.close();
      }
    } finally {
      db.close();
    }
  });

  it("continues after a partial matched page with same-timestamp IDs, preserves backpressure, and never spins on an unchanged cursor", async () => {
    const db = createClient({ url: ":memory:" });
    const sameTs = 5_000;
    const rows: LocalMessageIpcRow[] = [
      {
        messageId: "m_000_first",
        kind: "dm",
        fromName: "worker",
        fromAgentId: "a_target",
        toName: "Owner",
        toAgentId: "h_owner",
        threadId: null,
        topic: null,
        summary: null,
        body: "first match before rejected alias pages",
        provenanceJson: "{}",
        metadataJson: "{}",
        mentionJson: "[]",
        project: null,
        createdAt: sameTs,
      },
      ...Array.from({ length: 405 }, (_, i) => ({
        messageId: `m_001_rej_${String(i + 1).padStart(3, "0")}`,
        kind: "dm",
        fromName: "worker",
        fromAgentId: "a_other",
        toName: "Owner",
        toAgentId: "h_owner",
        threadId: null,
        topic: null,
        summary: null,
        body: `rejected ${i + 1}`,
        provenanceJson: "{}",
        metadataJson: "{}",
        mentionJson: "[]",
        project: null,
        createdAt: sameTs,
      })),
      {
        messageId: "m_002_second",
        kind: "dm",
        fromName: "worker",
        fromAgentId: "a_target",
        toName: "Owner",
        toAgentId: "h_owner",
        threadId: null,
        topic: null,
        summary: null,
        body: "second match after rejected alias pages",
        provenanceJson: "{}",
        metadataJson: "{}",
        mentionJson: "[]",
        project: null,
        createdAt: sameTs,
      },
    ];
    bindLocalMessagesPageReader(db, async (params) => {
      const limit = params.limit ?? 50;
      return rows
        .filter((r) => {
          if (params.afterCreatedAt !== undefined) {
            if (r.createdAt < params.afterCreatedAt) return false;
            if (r.createdAt === params.afterCreatedAt && params.afterMessageId && r.messageId <= params.afterMessageId) {
              return false;
            }
          }
          return true;
        })
        .sort((a, b) => (a.createdAt - b.createdAt) || (a.messageId < b.messageId ? -1 : a.messageId > b.messageId ? 1 : 0))
        .slice(0, limit);
    });

    const changeBus = new GatewayChangeBus();
    const fetchSpy = vi.fn((target, opts) =>
      canonicalMessagesForTargetAfterWithCursor(db, target, { ...opts, limit: 2 }),
    );
    const registry = createReadViewMessagePostRegistry({
      changeBus,
      fetchMessages: fetchSpy,
    });
    const deliveredOpen: string[] = [];
    const deliveredPaused: string[] = [];
    let pauseFirstSubscriber = true;
    const openSource = registry.createSource({
      target: { verb: "dm", name: "worker", agentId: "a_target" },
      after: sameTs,
      selfName: "Owner",
      selfAgentId: "h_owner",
      pollIntervalMs: 60_000,
      onMessage: (msg) => {
        deliveredOpen.push(msg.id);
        return true;
      },
    });
    const pausedSource = registry.createSource({
      target: { verb: "dm", name: "worker", agentId: "a_target" },
      after: sameTs,
      selfName: "Owner",
      selfAgentId: "h_owner",
      pollIntervalMs: 60_000,
      onMessage: (msg) => {
        if (pauseFirstSubscriber) {
          pauseFirstSubscriber = false;
          return false;
        }
        deliveredPaused.push(msg.id);
        return true;
      },
    });
    try {
      await Promise.all([openSource.ready, pausedSource.ready]);
      await vi.waitFor(() => expect(deliveredOpen).toEqual(["m_000_first", "m_002_second"]));
      expect(deliveredPaused).toEqual([]);

      pausedSource.resume?.();
      await vi.waitFor(() => expect(deliveredPaused).toEqual(["m_000_first", "m_002_second"]));
    } finally {
      openSource.close();
      pausedSource.close();
      registry.close();
      db.close();
    }

    // Unchanged nextCursor must never spin.
    const unchangedFetch = vi.fn(async () => ({
      messages: [] as MessagePostMessage[],
      nextCursor: { createdAt: 999, rowid: 0 },
    }));
    const noSpinRegistry = createReadViewMessagePostRegistry({
      fetchMessages: unchangedFetch,
      now: () => 1_000,
    });
    const noSpinSource = noSpinRegistry.createSource({
      target: { verb: "dm", name: "worker", agentId: "a_target" },
      after: 999,
      pollIntervalMs: 60_000,
      onMessage: vi.fn(),
    });
    try {
      await noSpinSource.ready;
      await Promise.resolve();
      await Promise.resolve();
      expect(unchangedFetch).toHaveBeenCalledTimes(1);
    } finally {
      noSpinSource.close();
      noSpinRegistry.close();
    }
  });
});
