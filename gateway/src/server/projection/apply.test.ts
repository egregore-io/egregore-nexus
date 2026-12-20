import { createClient, type Client } from "@libsql/client";
import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, beforeEach, describe, expect, it } from "vitest";

import { removeTempPath } from "../../test/removeTempPath";
import { migrateGatewayStore } from "../store/migrations";
import { pruneProjectionEventsBatch } from "../store/repos/events";
import { applyCanonicalProjection } from "./apply";

describe("canonical Gateway projection application", () => {
  let db: Client;
  let dbPath: string;
  beforeEach(async () => {
    dbPath = join(tmpdir(), `nexus-gateway-apply-${randomUUID()}.db`);
    db = createClient({ url: `file:${dbPath}` });
    await migrateGatewayStore(db);
    await db.batch([
      "DELETE FROM projection_events",
      "DELETE FROM projection_epoch_watermarks",
      "DELETE FROM projection_cursors",
      "DELETE FROM bus_messages",
      "DELETE FROM delivery_outcomes",
      "DELETE FROM notifications",
    ]);
  });
  afterEach(async () => {
    db.close();
    await removeTempPath(dbPath);
  });

  it("commits a materialized message and cursor in one transaction", async () => {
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
    const projected = (await db.execute(
      "SELECT message_id, body, provenance_json, metadata_json, mention_json FROM bus_messages",
    )).rows[0];
    expect(projected).toMatchObject({
      message_id: "m1",
      body: "hello",
      metadata_json: "{}",
      mention_json: "[]",
    });
    expect(JSON.parse(String(projected?.provenance_json))).toMatchObject({
      kind: "human",
      locality: "external",
      access: "guest",
    });
    expect((await db.execute("SELECT daemon_epoch, through_seq FROM projection_cursors")).rows)
      .toMatchObject([{ daemon_epoch: "boot-1", through_seq: 1 }]);
  });

  it("materializes canonical message metadata and mentions for receipt hooks", async () => {
    await applyCanonicalProjection(db, {
      eventId: "message:m_hook",
      daemonEpoch: "boot-1",
      seq: 1,
      occurredAt: 10,
      kind: "message.accepted",
      version: 1,
      payload: {
        messageId: "m_hook",
        scope: "thread",
        threadId: "t_release",
        body: "review",
        metadata: { nested: { source: "before_send" } },
        mention: ["fable"],
      },
    });

    const row = (await db.execute(
      "SELECT metadata_json, mention_json FROM bus_messages WHERE message_id = 'm_hook'",
    )).rows[0];
    expect(JSON.parse(String(row?.metadata_json))).toEqual({
      nested: { source: "before_send" },
    });
    expect(JSON.parse(String(row?.mention_json))).toEqual(["fable"]);
  });

  it("uses the projection ingest transaction as the sole idempotent outbox producer", async () => {
    await db.execute(`INSERT INTO transport_lane_bindings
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

    expect((await db.execute("SELECT * FROM transport_outbox")).rows).toMatchObject([{
      message_id: "m_transport",
      provider: "telegram",
      external_chat_id: "group-design",
      lane_kind: "thread",
      lane_name: "design",
      state: "pending",
    }]);
  });

  it("rolls back the source event and cursor when materialization rejects", async () => {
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
    expect((await db.execute("SELECT * FROM projection_events")).rows).toHaveLength(0);
    expect((await db.execute("SELECT * FROM projection_cursors")).rows).toHaveLength(0);
  });

  it("advances the cursor when a stable event id is replayed under a new daemon epoch", async () => {
    const base = {
      eventId: "message:m1",
      occurredAt: 10,
      kind: "message.accepted" as const,
      version: 1,
      payload: {
        messageId: "m1",
        scope: "dm",
        body: "hello",
        provenance: {},
        createdAt: 10,
      },
    };
    await applyCanonicalProjection(db, { ...base, daemonEpoch: "boot-1", seq: 1 });
    await expect(
      applyCanonicalProjection(db, { ...base, daemonEpoch: "boot-2", seq: 1 }),
    ).resolves.toBe("duplicate");
    expect((await db.execute("SELECT daemon_epoch, through_seq FROM projection_cursors")).rows)
      .toMatchObject([{ daemon_epoch: "boot-2", through_seq: 1 }]);
    expect((await db.execute("SELECT * FROM bus_messages")).rows).toHaveLength(1);
  });

  it("retires stale runtimes and rematerializes current runtimes on a daemon epoch change", async () => {
    const identity = (agentId: string, name: string, seq: number) => ({
      eventId: `identity:${agentId}`,
      daemonEpoch: "boot-1",
      seq,
      occurredAt: seq,
      kind: "identity.upserted" as const,
      version: 1,
      payload: { agentId, name, project: "default", defaultHarness: "codex" },
    });
    const runtime = (runtimeId: string, agentId: string, seq: number) => ({
      eventId: `runtime:${runtimeId}`,
      daemonEpoch: "boot-1",
      seq,
      occurredAt: seq,
      kind: "runtime.upserted" as const,
      version: 1,
      payload: {
        runtimeId,
        agentId,
        harness: "codex",
        transport: "acp",
        presence: "online",
        active: true,
      },
    });

    const staleIdentity = identity("a_stale", "stale-agent", 1);
    const staleRuntime = runtime("s_stale", "a_stale", 2);
    const currentIdentity = identity("a_current", "current-agent", 3);
    const currentRuntime = runtime("s_current", "a_current", 4);
    for (const event of [staleIdentity, staleRuntime, currentIdentity, currentRuntime]) {
      await applyCanonicalProjection(db, event);
    }

    await applyCanonicalProjection(db, {
      ...currentIdentity,
      daemonEpoch: "boot-2",
      seq: 1,
      occurredAt: 10,
    });
    await applyCanonicalProjection(db, {
      ...currentRuntime,
      daemonEpoch: "boot-2",
      seq: 2,
      occurredAt: 11,
    });

    expect((await db.execute(
      "SELECT runtime_id, status FROM runtime_descriptors ORDER BY runtime_id",
    )).rows).toMatchObject([
      { runtime_id: "s_current", status: "online" },
      { runtime_id: "s_stale", status: "stopped" },
    ]);
    expect((await db.execute(
      "SELECT agent_id FROM identities ORDER BY agent_id",
    )).rows).toMatchObject([
      { agent_id: "a_current" },
      { agent_id: "a_stale" },
    ]);
  });

  it("replays post-resume snapshots into missing and stopped descriptors without a spawn event", async () => {
    // Consumer-side composition guard. Producer registration + actual late connection replay
    // are exercised in core/crates/nexus/tests/registration_projection.rs.
    let seq = 0;
    for (const prior of ["missing", "stopped"] as const) {
      const agentId = `a_${prior}`;
      const runtimeId = `s_${prior}`;
      const apply = async (kind: "identity.upserted" | "runtime.upserted", payload: Record<string, unknown>) => {
        seq += 1;
        return applyCanonicalProjection(db, {
          eventId: `resume:${seq}`, daemonEpoch: "same-boot", seq, occurredAt: seq,
          kind, version: 1, payload,
        });
      };
      if (prior === "stopped") {
        await apply("identity.upserted", { agentId, name: prior, project: "default" });
        await apply("runtime.upserted", { agentId, runtimeId, sessionId: runtimeId, presence: "offline", active: false });
      }
      await apply("identity.upserted", { agentId, name: prior, project: "default", defaultHarness: "codex" });
      await apply("runtime.upserted", {
        agentId, runtimeId, sessionId: runtimeId, harness: "codex",
        presence: "online", active: true, stoppedAt: null,
      });
      expect((await db.execute({
        sql: "SELECT agent_id, session_id, status FROM runtime_descriptors WHERE runtime_id = ?",
        args: [runtimeId],
      })).rows).toMatchObject([{ agent_id: agentId, session_id: runtimeId, status: "online" }]);
    }
    expect((await db.execute("SELECT through_seq FROM projection_cursors WHERE daemon_epoch = 'same-boot'")).rows)
      .toMatchObject([{ through_seq: seq }]);
  });

  it("admits runtime.subagents.changed without touching runtime_descriptors", async () => {
    await applyCanonicalProjection(db, {
      eventId: "subagents:1",
      daemonEpoch: "boot-1",
      seq: 1,
      occurredAt: 100,
      kind: "identity.upserted",
      version: 1,
      payload: { agentId: "a_alpha", name: "alpha", project: "default" },
    });
    await applyCanonicalProjection(db, {
      eventId: "subagents:2",
      daemonEpoch: "boot-1",
      seq: 2,
      occurredAt: 101,
      kind: "runtime.upserted",
      version: 1,
      payload: {
        agentId: "a_alpha",
        runtimeId: "r_alpha",
        sessionId: "s_alpha",
        harness: "codex",
        presence: "online",
        active: true,
      },
    });
    await applyCanonicalProjection(db, {
      eventId: "subagents:3",
      daemonEpoch: "boot-1",
      seq: 3,
      occurredAt: 102,
      kind: "runtime.subagents.changed",
      version: 1,
      payload: { runtimeId: "r_alpha", agentId: "a_alpha" },
    });
    expect((await db.execute("SELECT runtime_id, status FROM runtime_descriptors")).rows).toMatchObject([
      { runtime_id: "r_alpha", status: "online" },
    ]);
    expect((await db.execute("SELECT through_seq FROM projection_cursors WHERE daemon_epoch = 'boot-1'")).rows)
      .toMatchObject([{ through_seq: 3 }]);
    await expect(applyCanonicalProjection(db, {
      eventId: "subagents:bad",
      daemonEpoch: "boot-1",
      seq: 4,
      occurredAt: 103,
      kind: "runtime.subagents.changed",
      version: 1,
      payload: { runtimeId: "r_alpha" },
    })).rejects.toThrow(/agentId/);
  });

  it("records an MCP ACL audit row for each projected metadata.role change, once, with the daemon's actor", async () => {
    const metadataEvent = (seq: number, revision: number, metadata: Record<string, unknown>) =>
      applyCanonicalProjection(db, {
        eventId: `id:meta:role:${seq}`,
        daemonEpoch: "boot-1",
        seq,
        occurredAt: 1_000 + seq,
        kind: "identity.metadata.updated",
        version: 1,
        payload: { agentId: "a_alpha", name: "alpha", metadata, revision },
      });
    const roleEvent = (revision: number, from: string | null, to: string | null) => ({
      last: { op: "role", kind: "role", from, to, actor: "operator", actorId: "session:local-operator", at: 5, revision },
      events: [],
    });
    const auditRows = async () => (await db.execute(
      "SELECT revision, actor, at, changes_json FROM mcp_acl_audit ORDER BY id",
    )).rows.map((row) => ({
      revision: Number(row.revision), actor: String(row.actor), at: Number(row.at),
      changes: JSON.parse(String(row.changes_json)),
    }));

    // First sighting without a daemon role event is an initial load, not an observed change.
    await metadataEvent(1, 1, { role: "worker" });
    expect(await auditRows()).toEqual([]);
    // A later revision changes the role and carries the daemon's role event.
    await metadataEvent(2, 2, { role: "lead", nexusAclAudit: roleEvent(2, "worker", "lead") });
    // A non-role change and a replayed/stale revision record nothing.
    await metadataEvent(3, 3, { role: "lead", nexusAclAudit: roleEvent(2, "worker", "lead"), lens: { x: 1 } });
    await metadataEvent(4, 2, { role: "stale" });
    // A role change without a matching daemon event records actor unknown.
    await metadataEvent(5, 4, { lens: { x: 1 } });
    expect(await auditRows()).toEqual([
      {
        revision: 0, actor: "session:local-operator", at: 1_002,
        changes: [{ op: "role", agentId: "a_alpha", role: { from: "worker", to: "lead" }, metadataRevision: 2 }],
      },
      {
        revision: 0, actor: "unknown", at: 1_005,
        changes: [{ op: "role", agentId: "a_alpha", role: { from: "lead", to: null }, metadataRevision: 4 }],
      },
    ]);
  });

  it("applies identity.metadata.updated and identity.upserted agentMetadata monotonically and deletes on identity.removed", async () => {
    await applyCanonicalProjection(db, {
      eventId: "id:1",
      daemonEpoch: "boot-1",
      seq: 1,
      occurredAt: 100,
      kind: "identity.upserted",
      version: 1,
      payload: {
        agentId: "a_alpha",
        name: "alpha",
        project: "default",
        agentMetadata: { lens: { jobRole: "initial" } },
        metadataRevision: 1,
      },
    });
    expect((await db.execute("SELECT agent_id, metadata_json, revision FROM agent_metadata WHERE agent_id = 'a_alpha'")).rows)
      .toMatchObject([{ agent_id: "a_alpha", metadata_json: JSON.stringify({ lens: { jobRole: "initial" } }), revision: 1 }]);

    await applyCanonicalProjection(db, {
      eventId: "id:meta:3",
      daemonEpoch: "boot-1",
      seq: 2,
      occurredAt: 101,
      kind: "identity.metadata.updated",
      version: 1,
      payload: {
        agentId: "a_alpha",
        name: "alpha",
        metadata: { lens: { jobRole: "lead", project: "nexus" } },
        revision: 3,
      },
    });
    // Stale revision must not rewind newer revision.
    await applyCanonicalProjection(db, {
      eventId: "id:meta:stale",
      daemonEpoch: "boot-1",
      seq: 3,
      occurredAt: 102,
      kind: "identity.metadata.updated",
      version: 1,
      payload: {
        agentId: "a_alpha",
        name: "alpha",
        metadata: { lens: { jobRole: "stale" } },
        revision: 2,
      },
    });
    await applyCanonicalProjection(db, {
      eventId: "id:upserted:stale",
      daemonEpoch: "boot-1",
      seq: 4,
      occurredAt: 103,
      kind: "identity.upserted",
      version: 1,
      payload: {
        agentId: "a_alpha",
        name: "alpha",
        project: "default",
        agentMetadata: { lens: { jobRole: "stale-upsert" } },
        metadataRevision: 1,
      },
    });

    const row = (await db.execute("SELECT metadata_json, revision FROM agent_metadata WHERE agent_id = 'a_alpha'")).rows[0];
    expect(row?.revision).toBe(3);
    expect(JSON.parse(String(row?.metadata_json))).toEqual({
      lens: { jobRole: "lead", project: "nexus" },
    });

    await applyCanonicalProjection(db, {
      eventId: "id:remove",
      daemonEpoch: "boot-1",
      seq: 5,
      occurredAt: 104,
      kind: "identity.removed",
      version: 1,
      payload: { agentId: "a_alpha" },
    });
    expect((await db.execute("SELECT * FROM agent_metadata WHERE agent_id = 'a_alpha'")).rows).toHaveLength(0);
  });

  it("preserves runtime transport over headed viewer backend (mux/tmux) across daemon restarts", async () => {
    const cases = [
      {
        runtimeId: "r_adopted_mux",
        agentId: "a_adopted_mux",
        harness: "agy",
        mode: "headed",
        backend: "mux",
        transport: "pty",
        expectedBackend: "pty",
        expectedMode: "headed",
      },
      {
        runtimeId: "r_adopted_tmux",
        agentId: "a_adopted_tmux",
        harness: "claude",
        mode: "headed",
        backend: "tmux",
        transport: "pty",
        expectedBackend: "pty",
        expectedMode: "headed",
      },
      {
        runtimeId: "r_headed_viewer_only",
        agentId: "a_headed_viewer_only",
        harness: "agy",
        mode: "headed",
        backend: "mux",
        transport: undefined,
        expectedBackend: "pty",
        expectedMode: "headed",
      },
      {
        runtimeId: "r_codex_headed",
        agentId: "a_codex_headed",
        harness: "codex",
        mode: "headed",
        backend: "mux",
        transport: "codex-appserver",
        expectedBackend: "codex-appserver",
        expectedMode: "headed",
      },
      {
        runtimeId: "r_opencode_headed",
        agentId: "a_opencode_headed",
        harness: "opencode",
        mode: undefined,
        backend: "mux",
        transport: "opencode-plugin",
        expectedBackend: "opencode-plugin",
        expectedMode: "headed",
      },
      {
        runtimeId: "r_headless_acp",
        agentId: "a_headless_acp",
        harness: "claude",
        mode: "headless",
        backend: "acp",
        transport: "acp",
        expectedBackend: "acp",
        expectedMode: "headless",
      },
    ];

    let seq = 0;
    for (const c of cases) {
      seq += 1;
      await applyCanonicalProjection(db, {
        eventId: `t622:id:${seq}`,
        daemonEpoch: "boot-t622",
        seq,
        occurredAt: seq,
        kind: "identity.upserted",
        version: 1,
        payload: { agentId: c.agentId, name: c.agentId, project: "default" },
      });
      seq += 1;
      await applyCanonicalProjection(db, {
        eventId: `t622:rt:${seq}`,
        daemonEpoch: "boot-t622",
        seq,
        occurredAt: seq,
        kind: "runtime.upserted",
        version: 1,
        payload: {
          runtimeId: c.runtimeId,
          sessionId: c.runtimeId,
          agentId: c.agentId,
          harness: c.harness,
          ...(c.mode ? { mode: c.mode } : {}),
          backend: c.backend,
          ...(c.transport ? { transport: c.transport } : {}),
          presence: "online",
          active: true,
        },
      });
      const row = (await db.execute({
        sql: "SELECT mode, backend FROM runtime_descriptors WHERE runtime_id = ?",
        args: [c.runtimeId],
      })).rows[0];
      expect(row).toMatchObject({ mode: c.expectedMode, backend: c.expectedBackend });
    }
  });

  it("classifies cross-epoch pruned stable-ID replays as duplicate without duplicating rows or overwriting newer delivery_outcomes", async () => {
    await db.execute(`INSERT INTO transport_lane_bindings
      (provider, external_chat_id, lane_kind, lane_name, created_at)
      VALUES ('telegram', 'group-r1', 'thread', 'r1-thread', 1)`);
    await applyCanonicalProjection(db, {
      eventId: "runtime:r_boot1",
      daemonEpoch: "boot-1",
      seq: 1,
      occurredAt: 10,
      kind: "runtime.upserted",
      version: 1,
      payload: {
        runtimeId: "r_boot1",
        agentId: "a_boot1",
        harness: "codex",
        presence: "online",
        active: true,
      },
    });
    const messageEvent = {
      eventId: "message:m_stable",
      daemonEpoch: "boot-1",
      seq: 2,
      occurredAt: 20,
      kind: "message.accepted" as const,
      version: 1,
      payload: {
        messageId: "m_stable",
        scope: "thread",
        threadId: "t_r1",
        toName: "r1-thread",
        fromAgentId: "a_boot1",
        body: "stable body",
        createdAt: 20,
      },
    };
    const notifEvent = {
      eventId: "notification:m_stable",
      daemonEpoch: "boot-1",
      seq: 3,
      occurredAt: 30,
      kind: "notification.emitted" as const,
      version: 1,
      payload: {
        messageId: "m_stable",
        threadId: "t_r1",
        fromName: "alpha",
        body: "stable body",
        createdAt: 30,
      },
    };
    const oldDelivery = {
      eventId: "delivery:m_stable:a_dest:1",
      daemonEpoch: "boot-1",
      seq: 4,
      occurredAt: 40,
      kind: "delivery.settled" as const,
      version: 1,
      payload: {
        messageId: "m_stable",
        recipientAgentId: "a_dest",
        state: "failed",
        errorReason: "timeout",
        failedAt: 40,
      },
    };
    const newerDelivery = {
      eventId: "delivery:m_stable:a_dest:2",
      daemonEpoch: "boot-1",
      seq: 5,
      occurredAt: 50,
      kind: "delivery.settled" as const,
      version: 1,
      payload: {
        messageId: "m_stable",
        recipientAgentId: "a_dest",
        state: "delivered",
        deliveredAt: 50,
      },
    };

    for (const ev of [messageEvent, notifEvent, oldDelivery, newerDelivery]) {
      await expect(applyCanonicalProjection(db, ev)).resolves.toBe("applied");
    }

    // Prune boot-1 rows except cursor head (seq=5).
    await pruneProjectionEventsBatch(db, { cutoffMs: 45, maxRows: 100, batchSize: 10 });
    expect((await db.execute("SELECT event_id FROM projection_events")).rows).toEqual([
      { event_id: "delivery:m_stable:a_dest:2" },
    ]);

    // Cross-epoch replay under boot-2 of pruned stable events:
    // 1) message:m_stable -> duplicate, retires r_boot1, advances cursor to boot-2, zero duplicate outbox/bus_messages.
    let epochChangedSeen = false;
    await expect(
      applyCanonicalProjection(
        db,
        { ...messageEvent, daemonEpoch: "boot-2", seq: 1, occurredAt: 100 },
        {
          onContext: (ctx) => {
            epochChangedSeen = ctx.epochChanged;
          },
        },
      ),
    ).resolves.toBe("duplicate");
    expect(epochChangedSeen).toBe(true);
    expect((await db.execute("SELECT status FROM runtime_descriptors WHERE runtime_id = 'r_boot1'")).rows[0]?.status).toBe("stopped");
    expect((await db.execute("SELECT * FROM bus_messages")).rows).toHaveLength(1);
    expect((await db.execute("SELECT * FROM transport_outbox")).rows).toHaveLength(1);

    // 2) notification:m_stable -> duplicate, zero duplicate notifications.
    await expect(
      applyCanonicalProjection(db, { ...notifEvent, daemonEpoch: "boot-2", seq: 2, occurredAt: 101 }),
    ).resolves.toBe("duplicate");
    expect((await db.execute("SELECT * FROM notifications")).rows).toHaveLength(1);

    // 3) stale delivery.settled from boot-1 -> duplicate, MUST NOT overwrite state='delivered' settled_at=50!
    await expect(
      applyCanonicalProjection(db, { ...oldDelivery, daemonEpoch: "boot-2", seq: 3, occurredAt: 102 }),
    ).resolves.toBe("duplicate");
    expect((await db.execute("SELECT state, settled_at FROM delivery_outcomes")).rows).toEqual([
      { state: "delivered", settled_at: 50 },
    ]);
    expect((await db.execute("SELECT daemon_epoch, through_seq FROM projection_cursors")).rows).toEqual([
      { daemon_epoch: "boot-2", through_seq: 3 },
    ]);
  });

  it("applies newer same-state delivery.settled retries in same epoch (including same-ms attempts) while rejecting stale/exact replays after prune", async () => {
    const firstAttempt = {
      eventId: "delivery:if1:1:failed",
      daemonEpoch: "boot-1",
      seq: 1,
      occurredAt: 100,
      kind: "delivery.settled" as const,
      version: 1,
      payload: {
        inFlightId: "if1",
        messageId: "m_retry",
        recipientAgentId: "a_dest",
        state: "failed",
        attempt: 1,
        failedAt: 100,
        errorCode: "E1",
        errorReason: "first",
      },
    };
    const secondAttempt = {
      eventId: "delivery:if1:2:failed",
      daemonEpoch: "boot-1",
      seq: 2,
      occurredAt: 200,
      kind: "delivery.settled" as const,
      version: 1,
      payload: {
        inFlightId: "if1",
        messageId: "m_retry",
        recipientAgentId: "a_dest",
        state: "failed",
        attempt: 2,
        failedAt: 200,
        errorCode: "E2",
        errorReason: "second",
      },
    };
    const thirdAttemptSameMs = {
      eventId: "delivery:if1:3:failed",
      daemonEpoch: "boot-1",
      seq: 3,
      occurredAt: 200,
      kind: "delivery.settled" as const,
      version: 1,
      payload: {
        inFlightId: "if1",
        messageId: "m_retry",
        recipientAgentId: "a_dest",
        state: "failed",
        attempt: 3,
        failedAt: 200,
        errorCode: "E3",
        errorReason: "third",
      },
    };

    await expect(applyCanonicalProjection(db, firstAttempt)).resolves.toBe("applied");
    await expect(applyCanonicalProjection(db, secondAttempt)).resolves.toBe("applied");
    await expect(applyCanonicalProjection(db, thirdAttemptSameMs)).resolves.toBe("applied");

    const row = (
      await db.execute(
        "SELECT state, settled_at, error_json, last_event_id FROM delivery_outcomes WHERE message_id = 'm_retry'",
      )
    ).rows[0];
    expect(row).toMatchObject({
      state: "failed",
      settled_at: 200,
      last_event_id: "delivery:if1:3:failed",
    });
    expect(JSON.parse(String(row?.error_json))).toEqual({
      code: "E3",
      reason: "third",
    });

    // Prune seq 1..2, keeping seq=3 cursor head; replaying pruned same-epoch seq=1 returns duplicate without overwrite.
    await pruneProjectionEventsBatch(db, { cutoffMs: 250, maxRows: 100, batchSize: 10 });
    await expect(applyCanonicalProjection(db, firstAttempt)).resolves.toBe("duplicate");
    expect(
      (await db.execute("SELECT last_event_id, error_json FROM delivery_outcomes WHERE message_id = 'm_retry'")).rows[0],
    ).toMatchObject({
      last_event_id: "delivery:if1:3:failed",
      error_json: JSON.stringify({ code: "E3", reason: "third" }),
    });
  });

  it("applies cross-epoch newer same-state delivery.settled retry after prune and rejects exact/stale replays", async () => {
    await applyCanonicalProjection(db, {
      eventId: "runtime:r_boot1",
      daemonEpoch: "boot-1",
      seq: 1,
      occurredAt: 10,
      kind: "runtime.upserted",
      version: 1,
      payload: {
        runtimeId: "r_boot1",
        agentId: "a_boot1",
        harness: "codex",
        presence: "online",
        active: true,
      },
    });
    await expect(
      applyCanonicalProjection(db, {
        eventId: "delivery:if1:1:failed",
        daemonEpoch: "boot-1",
        seq: 2,
        occurredAt: 100,
        kind: "delivery.settled",
        version: 1,
        payload: {
          inFlightId: "if1",
          messageId: "m_cross_retry",
          recipientAgentId: "a_dest",
          state: "failed",
          attempt: 1,
          failedAt: 100,
          errorCode: "E1",
          errorReason: "first",
        },
      }),
    ).resolves.toBe("applied");
    await expect(
      applyCanonicalProjection(db, {
        eventId: "message:m_boot1_tail",
        daemonEpoch: "boot-1",
        seq: 3,
        occurredAt: 150,
        kind: "message.accepted",
        version: 1,
        payload: { messageId: "m_boot1_tail", scope: "dm", body: "tail", createdAt: 150 },
      }),
    ).resolves.toBe("applied");

    // Prune boot-1 delivery:if1:1:failed (occurredAt=100 < 120).
    await pruneProjectionEventsBatch(db, { cutoffMs: 120, maxRows: 100, batchSize: 10 });
    expect(
      (await db.execute("SELECT 1 FROM projection_events WHERE event_id = 'delivery:if1:1:failed'")).rows,
    ).toHaveLength(0);

    // Cross-epoch newer same-state retry in boot-2: MUST apply, update delivery_outcomes, and retire boot-1 runtimes!
    const retryBoot2 = {
      eventId: "delivery:if1:2:failed",
      daemonEpoch: "boot-2",
      seq: 1,
      occurredAt: 200,
      kind: "delivery.settled" as const,
      version: 1,
      payload: {
        inFlightId: "if1",
        messageId: "m_cross_retry",
        recipientAgentId: "a_dest",
        state: "failed",
        attempt: 2,
        failedAt: 200,
        errorCode: "E2",
        errorReason: "second",
      },
    };
    await expect(applyCanonicalProjection(db, retryBoot2)).resolves.toBe("applied");
    expect((await db.execute("SELECT status FROM runtime_descriptors WHERE runtime_id = 'r_boot1'")).rows[0]?.status).toBe("stopped");
    const afterBoot2 = (
      await db.execute(
        "SELECT state, settled_at, error_json, last_event_id FROM delivery_outcomes WHERE message_id = 'm_cross_retry'",
      )
    ).rows[0];
    expect(afterBoot2).toMatchObject({
      state: "failed",
      settled_at: 200,
      last_event_id: "delivery:if1:2:failed",
    });
    expect(JSON.parse(String(afterBoot2?.error_json))).toEqual({
      code: "E2",
      reason: "second",
    });

    // Advance boot-2 and prune delivery:if1:2:failed so boot-3 replays hit isAlreadyAppliedStableCanonicalEvent.
    await expect(
      applyCanonicalProjection(db, {
        eventId: "message:m_boot2_tail",
        daemonEpoch: "boot-2",
        seq: 2,
        occurredAt: 300,
        kind: "message.accepted",
        version: 1,
        payload: { messageId: "m_boot2_tail", scope: "dm", body: "tail2", createdAt: 300 },
      }),
    ).resolves.toBe("applied");
    await pruneProjectionEventsBatch(db, { cutoffMs: 250, maxRows: 100, batchSize: 10 });
    expect(
      (await db.execute("SELECT 1 FROM projection_events WHERE event_id = 'delivery:if1:2:failed'")).rows,
    ).toHaveLength(0);

    // Exact replay of pruned delivery:if1:2:failed in boot-3 -> duplicate, no overwrite.
    await expect(
      applyCanonicalProjection(db, { ...retryBoot2, daemonEpoch: "boot-3", seq: 1, occurredAt: 400 }),
    ).resolves.toBe("duplicate");
    // Stale older timestamp replay in boot-3 -> duplicate, no overwrite.
    await expect(
      applyCanonicalProjection(db, {
        eventId: "delivery:if1:0:failed",
        daemonEpoch: "boot-3",
        seq: 2,
        occurredAt: 401,
        kind: "delivery.settled",
        version: 1,
        payload: {
          inFlightId: "if1",
          messageId: "m_cross_retry",
          recipientAgentId: "a_dest",
          state: "failed",
          attempt: 0,
          failedAt: 100,
          errorCode: "E0",
          errorReason: "stale-time",
        },
      }),
    ).resolves.toBe("duplicate");
    // Stale lower-attempt replay at identical settled_at=200 in boot-3 -> duplicate, no overwrite.
    await expect(
      applyCanonicalProjection(db, {
        eventId: "delivery:if1:1:failed",
        daemonEpoch: "boot-3",
        seq: 3,
        occurredAt: 402,
        kind: "delivery.settled",
        version: 1,
        payload: {
          inFlightId: "if1",
          messageId: "m_cross_retry",
          recipientAgentId: "a_dest",
          state: "failed",
          attempt: 1,
          failedAt: 200,
          errorCode: "E1",
          errorReason: "stale-attempt",
        },
      }),
    ).resolves.toBe("duplicate");

    expect(
      (await db.execute(
        "SELECT state, settled_at, error_json, last_event_id FROM delivery_outcomes WHERE message_id = 'm_cross_retry'",
      )).rows,
    ).toEqual([
      {
        state: "failed",
        settled_at: 200,
        error_json: JSON.stringify({ code: "E2", reason: "second" }),
        last_event_id: "delivery:if1:2:failed",
      },
    ]);
  });

  it("applies same-attempt delivered->acked transitions (newer ackedAt and same-ms) and rejects reverse stale delivered replays", async () => {
    // 1. Fresh same-epoch delivered -> acked with newer ackedAt (same attempt=1, same deliveredAt=100).
    await expect(
      applyCanonicalProjection(db, {
        eventId: "delivery:ack_newer:1:delivered",
        daemonEpoch: "boot-1",
        seq: 1,
        occurredAt: 100,
        kind: "delivery.settled",
        version: 1,
        payload: {
          inFlightId: "ack_newer",
          messageId: "m_ack_newer",
          recipientAgentId: "a_dest",
          state: "delivered",
          attempt: 1,
          deliveredAt: 100,
        },
      }),
    ).resolves.toBe("applied");
    await expect(
      applyCanonicalProjection(db, {
        eventId: "delivery:ack_newer:1:acked",
        daemonEpoch: "boot-1",
        seq: 2,
        occurredAt: 150,
        kind: "delivery.settled",
        version: 1,
        payload: {
          inFlightId: "ack_newer",
          messageId: "m_ack_newer",
          recipientAgentId: "a_dest",
          state: "acked",
          attempt: 1,
          deliveredAt: 100,
          ackedAt: 150,
        },
      }),
    ).resolves.toBe("applied");
    expect(
      (await db.execute(
        "SELECT state, settled_at, last_event_id FROM delivery_outcomes WHERE message_id = 'm_ack_newer'",
      )).rows,
    ).toEqual([
      { state: "acked", settled_at: 150, last_event_id: "delivery:ack_newer:1:acked" },
    ]);

    // 2. Fresh same-epoch delivered -> acked in the exact same millisecond (ackedAt === deliveredAt === 500).
    await expect(
      applyCanonicalProjection(db, {
        eventId: "delivery:ack_same_ms:1:delivered",
        daemonEpoch: "boot-1",
        seq: 3,
        occurredAt: 500,
        kind: "delivery.settled",
        version: 1,
        payload: {
          inFlightId: "ack_same_ms",
          messageId: "m_ack_same_ms",
          recipientAgentId: "a_dest",
          state: "delivered",
          attempt: 1,
          deliveredAt: 500,
        },
      }),
    ).resolves.toBe("applied");
    await expect(
      applyCanonicalProjection(db, {
        eventId: "delivery:ack_same_ms:1:acked",
        daemonEpoch: "boot-1",
        seq: 4,
        occurredAt: 500,
        kind: "delivery.settled",
        version: 1,
        payload: {
          inFlightId: "ack_same_ms",
          messageId: "m_ack_same_ms",
          recipientAgentId: "a_dest",
          state: "acked",
          attempt: 1,
          deliveredAt: 500,
          ackedAt: 500,
        },
      }),
    ).resolves.toBe("applied");
    expect(
      (await db.execute(
        "SELECT state, settled_at, last_event_id FROM delivery_outcomes WHERE message_id = 'm_ack_same_ms'",
      )).rows,
    ).toEqual([
      { state: "acked", settled_at: 500, last_event_id: "delivery:ack_same_ms:1:acked" },
    ]);

    // 3. Seed another delivered row, advance & prune boot-1, then verify cross-epoch same-ms acked
    //    applies and reverse stale delivered replays (older timestamp AND same-ms) stay duplicate.
    await expect(
      applyCanonicalProjection(db, {
        eventId: "delivery:ack_cross:1:delivered",
        daemonEpoch: "boot-1",
        seq: 5,
        occurredAt: 600,
        kind: "delivery.settled",
        version: 1,
        payload: {
          inFlightId: "ack_cross",
          messageId: "m_ack_cross",
          recipientAgentId: "a_dest",
          state: "delivered",
          attempt: 1,
          deliveredAt: 600,
        },
      }),
    ).resolves.toBe("applied");
    await expect(
      applyCanonicalProjection(db, {
        eventId: "message:m_ack_tail",
        daemonEpoch: "boot-1",
        seq: 6,
        occurredAt: 700,
        kind: "message.accepted",
        version: 1,
        payload: { messageId: "m_ack_tail", scope: "dm", body: "tail", createdAt: 700 },
      }),
    ).resolves.toBe("applied");
    await pruneProjectionEventsBatch(db, { cutoffMs: 650, maxRows: 100, batchSize: 20 });

    // Cross-epoch same-ms delivered -> acked after delivered receipt was pruned -> applied.
    await expect(
      applyCanonicalProjection(db, {
        eventId: "delivery:ack_cross:1:acked",
        daemonEpoch: "boot-2",
        seq: 1,
        occurredAt: 600,
        kind: "delivery.settled",
        version: 1,
        payload: {
          inFlightId: "ack_cross",
          messageId: "m_ack_cross",
          recipientAgentId: "a_dest",
          state: "acked",
          attempt: 1,
          deliveredAt: 600,
          ackedAt: 600,
        },
      }),
    ).resolves.toBe("applied");

    // Reverse stale replay in boot-2 for older-timestamp acked row -> duplicate, stays acked.
    await expect(
      applyCanonicalProjection(db, {
        eventId: "delivery:ack_newer:1:delivered",
        daemonEpoch: "boot-2",
        seq: 2,
        occurredAt: 800,
        kind: "delivery.settled",
        version: 1,
        payload: {
          inFlightId: "ack_newer",
          messageId: "m_ack_newer",
          recipientAgentId: "a_dest",
          state: "delivered",
          attempt: 1,
          deliveredAt: 100,
        },
      }),
    ).resolves.toBe("duplicate");

    // Reverse stale replay in boot-2 for same-ms acked row -> duplicate, stays acked.
    await expect(
      applyCanonicalProjection(db, {
        eventId: "delivery:ack_same_ms:1:delivered",
        daemonEpoch: "boot-2",
        seq: 3,
        occurredAt: 801,
        kind: "delivery.settled",
        version: 1,
        payload: {
          inFlightId: "ack_same_ms",
          messageId: "m_ack_same_ms",
          recipientAgentId: "a_dest",
          state: "delivered",
          attempt: 1,
          deliveredAt: 500,
        },
      }),
    ).resolves.toBe("duplicate");

    expect(
      (await db.execute(
        "SELECT message_id, state, settled_at, last_event_id FROM delivery_outcomes WHERE message_id IN ('m_ack_newer', 'm_ack_same_ms', 'm_ack_cross') ORDER BY message_id",
      )).rows,
    ).toEqual([
      { message_id: "m_ack_cross", state: "acked", settled_at: 600, last_event_id: "delivery:ack_cross:1:acked" },
      { message_id: "m_ack_newer", state: "acked", settled_at: 150, last_event_id: "delivery:ack_newer:1:acked" },
      { message_id: "m_ack_same_ms", state: "acked", settled_at: 500, last_event_id: "delivery:ack_same_ms:1:acked" },
    ]);
  });

  it("projects delivery_outcome_unknown as state='unknown' without peer failure, and lets same-ms delivered supersede it", async () => {
    await expect(
      applyCanonicalProjection(db, {
        eventId: "delivery:unk_1:1:unknown",
        daemonEpoch: "boot-t1098",
        seq: 1,
        occurredAt: 500,
        kind: "delivery.settled",
        version: 1,
        payload: {
          inFlightId: "unk_1",
          messageId: "m_unk_peer",
          recipientAgentId: "a_triage",
          recipientSessionId: "s_triage",
          state: "unknown",
          attempt: 1,
          failedAt: 500,
          errorCode: "delivery_outcome_unknown",
          errorReason: "headed_delivery_uncertain: composer unreadable after Enter",
          errorDetails: null,
        },
      }),
    ).resolves.toBe("applied");

    expect(
      (await db.execute(
        "SELECT state, settled_at, error_json, last_event_id FROM delivery_outcomes WHERE message_id = 'm_unk_peer'",
      )).rows,
    ).toEqual([
      {
        state: "unknown",
        settled_at: 500,
        error_json: JSON.stringify({
          code: "delivery_outcome_unknown",
          reason: "headed_delivery_uncertain: composer unreadable after Enter",
          details: null,
        }),
        last_event_id: "delivery:unk_1:1:unknown",
      },
    ]);
    expect(
      (await db.execute("SELECT COUNT(*) AS n FROM peer_delivery_failures")).rows[0]?.n,
    ).toBe(0);

    // Same-ms delivered must supersede unknown (phase rank 3 > 2).
    await expect(
      applyCanonicalProjection(db, {
        eventId: "delivery:unk_1:1:delivered",
        daemonEpoch: "boot-t1098",
        seq: 2,
        occurredAt: 500,
        kind: "delivery.settled",
        version: 1,
        payload: {
          inFlightId: "unk_1",
          messageId: "m_unk_peer",
          recipientAgentId: "a_triage",
          recipientSessionId: "s_triage",
          state: "delivered",
          attempt: 1,
          deliveredAt: 500,
        },
      }),
    ).resolves.toBe("applied");

    // Stale replay of unknown must not regress delivered back to unknown.
    await expect(
      applyCanonicalProjection(db, {
        eventId: "delivery:unk_1:1:unknown",
        daemonEpoch: "boot-t1098-b",
        seq: 1,
        occurredAt: 500,
        kind: "delivery.settled",
        version: 1,
        payload: {
          inFlightId: "unk_1",
          messageId: "m_unk_peer",
          recipientAgentId: "a_triage",
          recipientSessionId: "s_triage",
          state: "unknown",
          attempt: 1,
          failedAt: 500,
          errorCode: "delivery_outcome_unknown",
          errorReason: "headed_delivery_uncertain: composer unreadable after Enter",
          errorDetails: null,
        },
      }),
    ).resolves.toBe("duplicate");

    expect(
      (await db.execute("SELECT state FROM delivery_outcomes WHERE message_id = 'm_unk_peer'")).rows,
    ).toEqual([{ state: "delivered" }]);
  });

  it("persists and preserves runtime_descriptors.started_at across same-session upserts, presence, stops, and relaunches", async () => {
    await applyCanonicalProjection(db, {
      eventId: "id:start",
      daemonEpoch: "boot-1",
      seq: 1,
      occurredAt: 900,
      kind: "identity.upserted",
      version: 1,
      payload: { agentId: "a_start", name: "starter", project: "default", defaultHarness: "claude" },
    });
    await applyCanonicalProjection(db, {
      eventId: "rt:start:1",
      daemonEpoch: "boot-1",
      seq: 2,
      occurredAt: 1000,
      kind: "runtime.upserted",
      version: 1,
      payload: {
        runtimeId: "r_start",
        sessionId: "s_start_1",
        agentId: "a_start",
        harness: "claude",
        transport: "pty",
        presence: "online",
        active: true,
        startedAt: 950,
      },
    });
    await applyCanonicalProjection(db, {
      eventId: "rt:start:2",
      daemonEpoch: "boot-1",
      seq: 3,
      occurredAt: 1500,
      kind: "runtime.upserted",
      version: 1,
      payload: {
        runtimeId: "r_start",
        sessionId: "s_start_1",
        agentId: "a_start",
        harness: "claude",
        transport: "pty",
        presence: "busy",
        active: true,
      },
    });
    await applyCanonicalProjection(db, {
      eventId: "pres:start:1",
      daemonEpoch: "boot-1",
      seq: 4,
      occurredAt: 2000,
      kind: "presence.changed",
      version: 1,
      payload: { runtimeId: "r_start", presence: "online" },
    });
    await applyCanonicalProjection(db, {
      eventId: "stop:start:1",
      daemonEpoch: "boot-1",
      seq: 5,
      occurredAt: 2200,
      kind: "runtime.stopped",
      version: 1,
      payload: { runtimeId: "r_start" },
    });
    expect((await db.execute({
      sql: "SELECT session_id, status, started_at, updated_at FROM runtime_descriptors WHERE runtime_id = 'r_start'",
    })).rows[0]).toMatchObject({
      session_id: "s_start_1",
      status: "stopped",
      started_at: 950,
      updated_at: 2200,
    });

    // Relaunch with new session_id updates started_at to explicit startedAt or occurredAt fallback.
    await applyCanonicalProjection(db, {
      eventId: "rt:start:3",
      daemonEpoch: "boot-1",
      seq: 6,
      occurredAt: 3100,
      kind: "runtime.upserted",
      version: 1,
      payload: {
        runtimeId: "r_start",
        sessionId: "s_start_2",
        agentId: "a_start",
        harness: "claude",
        transport: "pty",
        presence: "online",
        active: true,
        startedAt: 3000,
      },
    });
    expect((await db.execute({
      sql: "SELECT session_id, started_at, updated_at FROM runtime_descriptors WHERE runtime_id = 'r_start'",
    })).rows[0]).toMatchObject({ session_id: "s_start_2", started_at: 3000, updated_at: 3100 });

    await applyCanonicalProjection(db, {
      eventId: "rt:start:4",
      daemonEpoch: "boot-1",
      seq: 7,
      occurredAt: 4000,
      kind: "runtime.upserted",
      version: 1,
      payload: {
        runtimeId: "r_start",
        sessionId: "s_start_3",
        agentId: "a_start",
        harness: "claude",
        transport: "pty",
        presence: "online",
        active: true,
      },
    });
    expect((await db.execute({
      sql: "SELECT session_id, started_at, updated_at FROM runtime_descriptors WHERE runtime_id = 'r_start'",
    })).rows[0]).toMatchObject({ session_id: "s_start_3", started_at: 4000, updated_at: 4000 });

    // Pre-migration legacy row with NULL started_at never fabricates start from a same-session upsert
    // lacking explicit startedAt, but adopts a later explicit positive startedAt.
    await db.execute({
      sql: `INSERT INTO runtime_descriptors
            (runtime_id, agent_id, session_id, harness, mode, status, started_at, updated_at)
            VALUES ('r_legacy', 'a_start', 's_legacy', 'claude', 'headed', 'online', NULL, 4100)`,
    });
    await applyCanonicalProjection(db, {
      eventId: "rt:legacy:1",
      daemonEpoch: "boot-1",
      seq: 8,
      occurredAt: 5000,
      kind: "runtime.upserted",
      version: 1,
      payload: {
        runtimeId: "r_legacy",
        sessionId: "s_legacy",
        agentId: "a_start",
        harness: "claude",
        transport: "pty",
        presence: "busy",
        active: true,
      },
    });
    expect((await db.execute({
      sql: "SELECT started_at, updated_at FROM runtime_descriptors WHERE runtime_id = 'r_legacy'",
    })).rows[0]).toMatchObject({ started_at: null, updated_at: 5000 });

    await applyCanonicalProjection(db, {
      eventId: "rt:legacy:2",
      daemonEpoch: "boot-1",
      seq: 9,
      occurredAt: 5200,
      kind: "runtime.upserted",
      version: 1,
      payload: {
        runtimeId: "r_legacy",
        sessionId: "s_legacy",
        agentId: "a_start",
        harness: "claude",
        transport: "pty",
        presence: "online",
        active: true,
        startedAt: 420,
      },
    });
    expect((await db.execute({
      sql: "SELECT started_at, updated_at FROM runtime_descriptors WHERE runtime_id = 'r_legacy'",
    })).rows[0]).toMatchObject({ started_at: 420, updated_at: 5200 });
  });

  it("backfills delivery_outcomes.attempted_at from bus_messages.created_at and preserves earliest attempt on updates", async () => {
    await applyCanonicalProjection(db, {
      eventId: "message:m_lat_1",
      daemonEpoch: "boot-1",
      seq: 1,
      occurredAt: 1000,
      kind: "message.accepted",
      version: 1,
      payload: {
        messageId: "m_lat_1",
        scope: "dm",
        fromName: "owner",
        toAgentId: "a_rover",
        body: "latency check",
        createdAt: 1000,
      },
    });

    // Settlement without explicit attemptedAt backfills from bus_messages.created_at (1000), not occurredAt (1450).
    await applyCanonicalProjection(db, {
      eventId: "delivery:m_lat_1:1",
      daemonEpoch: "boot-1",
      seq: 2,
      occurredAt: 1450,
      kind: "delivery.settled",
      version: 1,
      payload: {
        messageId: "m_lat_1",
        recipientAgentId: "a_rover",
        recipientSessionId: "s_rover",
        state: "delivered",
        settledAt: 1450,
      },
    });

    const firstRow = (await db.execute({
      sql: "SELECT attempted_at, settled_at, state FROM delivery_outcomes WHERE message_id = 'm_lat_1' AND recipient_agent_id = 'a_rover'",
    })).rows[0];
    expect(firstRow).toMatchObject({ attempted_at: 1000, settled_at: 1450, state: "delivered" });
    expect(Number(firstRow?.settled_at) - Number(firstRow?.attempted_at)).toBe(450);

    // Subsequent update on the same (message_id, recipient_agent_id) keeps MIN(attempted_at) while updating settled_at.
    await applyCanonicalProjection(db, {
      eventId: "delivery:m_lat_1:2",
      daemonEpoch: "boot-1",
      seq: 3,
      occurredAt: 1900,
      kind: "delivery.settled",
      version: 1,
      payload: {
        messageId: "m_lat_1",
        recipientAgentId: "a_rover",
        recipientSessionId: "s_rover",
        state: "delivered",
        attemptedAt: 1600,
        settledAt: 1900,
      },
    });

    const secondRow = (await db.execute({
      sql: "SELECT attempted_at, settled_at FROM delivery_outcomes WHERE message_id = 'm_lat_1' AND recipient_agent_id = 'a_rover'",
    })).rows[0];
    expect(secondRow).toMatchObject({ attempted_at: 1000, settled_at: 1900 });
  });
});
