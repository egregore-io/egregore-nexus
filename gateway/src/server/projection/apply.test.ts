import { createClient, type Client } from "@libsql/client";
import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, beforeEach, describe, expect, it } from "vitest";

import { removeTempPath } from "../../test/removeTempPath";
import { migrateGatewayStore } from "../store/migrations";
import { applyGatewayDurableTestSchema } from "../store/tests/durableTestSchema";
import { applyCanonicalProjection } from "./apply";

describe("canonical Gateway projection application", () => {
  let db: Client;
  let dbPath: string;
  beforeEach(async () => {
    dbPath = join(tmpdir(), `nexus-gateway-apply-${randomUUID()}.db`);
    db = createClient({ url: `file:${dbPath}` });
    await migrateGatewayStore(db);
    await applyGatewayDurableTestSchema(db);
  });
  afterEach(async () => {
    db.close();
    await removeTempPath(dbPath);
  });

  it("commits a valid message projection and durable cursor atomically", async () => {
    await expect(
      applyCanonicalProjection(db, {
        eventId: "message:m1",
        daemonEpoch: "boot-1",
        seq: 1,
        occurredAt: 10,
        kind: "message.accepted",
        version: 1,
        payload: {
          messageId: "m1",
          scope: "dm",
          fromName: "alpha",
          toAgentId: "a_blake",
          body: "hello",
          provenance: {
            from: "alpha",
            kind: "human",
            locality: "external",
            access: "guest",
          },
          project: "metadata-only",
          createdAt: 10,
        },
      }),
    ).resolves.toBe("applied");

    expect(
      (await db.execute("SELECT daemon_epoch, last_seq FROM gateway_projection_cursors WHERE consumer_id = 'daemon'")).rows,
    ).toMatchObject([{ daemon_epoch: "boot-1", last_seq: 1 }]);
  });

  it("uses the projection ingest transaction as the sole idempotent outbox producer", async () => {
    await db.execute(`INSERT INTO gateway_transport_lane_bindings
      (provider, external_chat_id, lane_kind, lane_name, created_at)
      VALUES ('telegram', 'group-design', 'thread', 'design', 1)`);
    const event = {
      eventId: "message:m_transport",
      daemonEpoch: "boot-1",
      seq: 1,
      occurredAt: 10,
      kind: "message.accepted" as const,
      version: 1,
      payload: {
        messageId: "m_transport",
        scope: "thread",
        threadId: "t_design",
        toName: "design",
        fromAgentId: "a_author",
        body: "ship it",
        createdAt: 10,
      },
    };

    await expect(applyCanonicalProjection(db, event)).resolves.toBe("applied");
    await expect(applyCanonicalProjection(db, event)).resolves.toBe("duplicate");
    await expect(applyCanonicalProjection(db, {
      ...event,
      daemonEpoch: "boot-2",
      seq: 1,
    })).resolves.toBe("duplicate");

    expect((await db.execute("SELECT * FROM gateway_transport_outbox")).rows).toMatchObject([{
      message_id: "m_transport",
      provider: "telegram",
      external_chat_id: "group-design",
      lane_kind: "thread",
      lane_name: "design",
      state: "pending",
    }]);
  });

  it("rolls back the cursor when payload validation rejects", async () => {
    await expect(
      applyCanonicalProjection(db, {
        eventId: "message:bad",
        daemonEpoch: "boot-1",
        seq: 1,
        occurredAt: 10,
        kind: "message.accepted",
        version: 1,
        payload: { messageId: "bad" },
      }),
    ).rejects.toThrow(/requires/i);
    expect((await db.execute("SELECT * FROM gateway_projection_cursors")).rows).toHaveLength(0);
  });

  it("advances the cursor when a stable event id is replayed under a new daemon epoch", async () => {
    const base = {
      eventId: "message:m_stable",
      daemonEpoch: "boot-1",
      seq: 1,
      occurredAt: 10,
      kind: "message.accepted" as const,
      version: 1,
      payload: {
        messageId: "m_stable",
        scope: "dm",
        fromName: "alpha",
        toAgentId: "a_blake",
        body: "stable",
        createdAt: 10,
      },
    };
    expect(await applyCanonicalProjection(db, base)).toBe("applied");
    expect(await applyCanonicalProjection(db, { ...base, daemonEpoch: "boot-2", seq: 1 })).toBe("duplicate");
    expect(
      (await db.execute("SELECT daemon_epoch, last_seq FROM gateway_projection_cursors WHERE consumer_id = 'daemon'")).rows,
    ).toMatchObject([{ daemon_epoch: "boot-2", last_seq: 1 }]);
  });

  it("admits runtime.subagents.changed cleanly and advances cursor", async () => {
    await expect(
      applyCanonicalProjection(db, {
        eventId: "subagents:r1:1",
        daemonEpoch: "boot-1",
        seq: 1,
        occurredAt: 10,
        kind: "runtime.subagents.changed",
        version: 1,
        payload: { runtimeId: "r1", agentId: "a1" },
      }),
    ).resolves.toBe("applied");
    expect(
      (await db.execute("SELECT last_seq FROM gateway_projection_cursors WHERE consumer_id = 'daemon'")).rows,
    ).toMatchObject([{ last_seq: 1 }]);
  });

  it("records an MCP ACL audit row for projected metadata.role changes once with the daemon actor", async () => {
    const ev = {
      eventId: "meta:role:1",
      daemonEpoch: "boot-1",
      seq: 1,
      occurredAt: 100,
      kind: "identity.metadata.updated" as const,
      version: 1,
      payload: {
        agentId: "a_worker",
        revision: 2,
        metadata: {
          mcpRole: "reviewer",
          nexusAclAudit: {
            last: {
              kind: "role",
              revision: 2,
              actor: "operator-alice",
              from: "worker",
              to: "reviewer",
            },
          },
        },
      },
    };
    expect(await applyCanonicalProjection(db, ev)).toBe("applied");
    expect(await applyCanonicalProjection(db, ev)).toBe("duplicate");
    const audits = (await db.execute("SELECT * FROM gateway_mcp_acl_audit")).rows;
    expect(audits).toHaveLength(1);
    expect(audits[0]).toMatchObject({
      actor: "operator-alice",
    });
    expect(String(audits[0]?.changes_json)).toContain("a_worker");
  });

  it("applies newer same-state delivery.settled retries and rejects stale or exact replays", async () => {
    const makeDelivery = (
      daemonEpoch: string,
      seq: number,
      attempt: number,
      failedAt: number,
      state: "failed" | "delivered" | "acked" | "unknown",
    ) => ({
      eventId: `delivery:if1:${attempt}:${state}`,
      daemonEpoch,
      seq,
      occurredAt: failedAt,
      kind: "delivery.settled" as const,
      version: 1,
      payload: {
        inFlightId: "if1",
        messageId: "m_del",
        recipientAgentId: "a_dest",
        state,
        attempt,
        ...(state === "failed"
          ? { failedAt, errorCode: `E${attempt}`, errorReason: `reason-${attempt}` }
          : state === "delivered"
            ? { deliveredAt: failedAt }
            : state === "acked"
              ? { ackedAt: failedAt }
              : { settledAt: failedAt }),
      },
    });

    expect(await applyCanonicalProjection(db, makeDelivery("boot-1", 1, 1, 100, "failed"))).toBe("applied");
    expect(await applyCanonicalProjection(db, makeDelivery("boot-1", 2, 2, 200, "failed"))).toBe("applied");
    expect(await applyCanonicalProjection(db, makeDelivery("boot-1", 3, 3, 200, "failed"))).toBe("applied");
    // Cross-epoch newer attempt applies; exact or stale attempt is duplicate.
    expect(await applyCanonicalProjection(db, makeDelivery("boot-2", 1, 4, 300, "failed"))).toBe("applied");
    expect(await applyCanonicalProjection(db, makeDelivery("boot-3", 1, 4, 300, "failed"))).toBe("duplicate");
    expect(await applyCanonicalProjection(db, makeDelivery("boot-3", 2, 3, 300, "failed"))).toBe("duplicate");
    // Same-attempt unknown -> delivered -> acked applies; reverse stale unknown or delivered is duplicate.
    expect(await applyCanonicalProjection(db, makeDelivery("boot-3", 3, 5, 400, "unknown"))).toBe("applied");
    expect(await applyCanonicalProjection(db, makeDelivery("boot-3", 4, 5, 400, "delivered"))).toBe("applied");
    expect(await applyCanonicalProjection(db, makeDelivery("boot-3", 5, 5, 400, "unknown"))).toBe("duplicate");
    expect(await applyCanonicalProjection(db, makeDelivery("boot-3", 6, 5, 400, "acked"))).toBe("applied");
    expect(await applyCanonicalProjection(db, makeDelivery("boot-3", 7, 5, 400, "delivered"))).toBe("duplicate");
  });

  it("persists peer-tagged DM metadata into gateway_peer_messages and enqueues mention obligations", async () => {
    await db.execute(
      `INSERT INTO core_shared_threads_v1 (thread_id, name, created_at) VALUES ('t_general', 'general', 1)`,
    );
    await db.execute(
      `INSERT INTO gateway_transport_lane_bindings (provider, external_chat_id, lane_kind, lane_name, created_at, account_id)
       VALUES ('slack', 'C123', 'thread', 'general', 1, '')`,
    );

    const peerDmRes = await applyCanonicalProjection(db, {
      eventId: "message:m_peer_dm",
      daemonEpoch: "boot-1",
      seq: 1,
      occurredAt: 100,
      kind: "message.accepted",
      version: 1,
      payload: {
        messageId: "m_peer_dm",
        scope: "dm",
        fromName: "sender",
        toName: "peer@remote",
        body: "hello across peer link",
        metadata: { peer: { node: "remote", remoteName: "peer" } },
        createdAt: 100,
      },
    });
    expect(peerDmRes).toBe("applied");
    const peerRows = (
      await db.execute("SELECT message_id, metadata_json, body FROM gateway_peer_messages WHERE message_id = 'm_peer_dm'")
    ).rows;
    expect(peerRows).toHaveLength(1);
    expect(JSON.parse(String(peerRows[0]!.metadata_json))).toEqual({
      peer: { node: "remote", remoteName: "peer" },
    });

    const threadMentionRes = await applyCanonicalProjection(db, {
      eventId: "message:m_thread_mention",
      daemonEpoch: "boot-1",
      seq: 2,
      occurredAt: 200,
      kind: "message.accepted",
      version: 1,
      payload: {
        messageId: "m_thread_mention",
        scope: "thread",
        threadId: "t_general",
        fromName: "sender",
        body: "ping @operator on general",
        mentions: ["operator"],
        createdAt: 200,
      },
    });
    expect(threadMentionRes).toBe("applied");
    const outboxRows = (
      await db.execute("SELECT message_id, provider, external_chat_id FROM gateway_transport_outbox WHERE message_id = 'm_thread_mention'")
    ).rows;
    expect(outboxRows).toMatchObject([{ message_id: "m_thread_mention", provider: "slack", external_chat_id: "C123" }]);
  });
});
