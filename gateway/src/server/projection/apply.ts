import type { Client, Transaction } from "@libsql/client";
import {
  enqueuePeerDeliveryFailure,
  reconcilePendingDeliveryFailureForMessage,
  wakePeerDeliveryFailures,
} from "../peer/deliveryFailure";
import { parseRuntimeModelReport, readStoredModelReport } from "./modelReport";
import { parseRuntimeSupervisionChange, parseRuntimeSupervisionReport, readStoredSupervisionReport } from "./supervisionReport";

import {
  advanceProjectionCursor,
  getProjectionCursor,
  insertProjectionEvent,
  applyProjectionEvent,
  isRetiredProjectionEpoch,
  type ApplyProjectionEventOptions,
  type GatewayProjectionRecord,
} from "../store/repos/events";
import {
  durableTopicForKind,
  insertDurableEvent,
  type DurableEventTopic,
} from "../store/repos/durableEvents";
import { isClassAProjectionKind } from "../now/nowStore.mjs";
import { enqueueAfterCommitObligation } from "../store/repos/afterCommitObligations";
import { agentRoleChangeAuditStatement } from "../mcp/acl";
import {
  enqueueObligationsForMessage,
  notifyTransportOutbox,
} from "../transport/outbox";

export interface ApplyCanonicalProjectionOptions extends ApplyProjectionEventOptions {
  /**
   * When true, atomically record a durable post-commit admission obligation inside the
   * exact same SQLite transaction as a newly inserted `bus_messages` row.
   */
  recordAfterCommitObligation?: boolean;
  /**
   * When true (Phase 2 default in GatewayProjectionService), Class A status churn is NOT
   * written to `projection_events`.
   */
  skipClassAProjectionEventLog?: boolean;
  /**
   * When true (Phase 1 `durable.event` / `raw.durable` frames), Class B durable facts are
   * written ONLY to `durable_events` and never to `projection_events`.
   */
  skipLegacyProjectionEventLog?: boolean;
}

export interface CanonicalProjectionEvent extends GatewayProjectionRecord {
  version: number;
  kind:
    | "identity.upserted"
    | "identity.removed"
    | "identity.metadata.updated"
    | "identity.lifecycle"
    | "runtime.upserted"
    | "runtime.stopped"
    | "thread.declared"
    | "thread.membership.changed"
    | "topic.declared"
    | "topic.subscription.changed"
    | "message.accepted"
    | "delivery.settled"
    | "notification.emitted"
    | "grant.audit"
    | "presence.changed"
    | "runtime.subagents.changed"
    | "runtime.supervision.changed";
}

/** Apply one canonical daemon fact and advance its cursor in the same Gateway transaction. */
export async function applyCanonicalProjection(
  db: Client,
  event: CanonicalProjectionEvent,
  options?: ApplyCanonicalProjectionOptions,
): Promise<"applied" | "duplicate"> {
  if (event.version !== 1) {
    throw new Error(`unsupported projection version ${event.version}`);
  }
  const recordAfterCommitObligation = options?.recordAfterCommitObligation ?? false;
  let wakeDeliveryFailures = false;
  const onDeliveryFailureRecorded = () => {
    wakeDeliveryFailures = true;
  };
  const isClassA = isClassAProjectionKind(event.kind);
  const durableTopic = durableTopicForKind(event.kind);

  let result: "applied" | "duplicate";
  if (isClassA && options?.skipClassAProjectionEventLog) {
    result = await applyClassAWithoutEventLog(db, "daemon", event, options);
  } else if (durableTopic && options?.skipLegacyProjectionEventLog) {
    result = await applyDurableOnlyEvent(
      db,
      "daemon",
      event,
      durableTopic,
      recordAfterCommitObligation,
      options,
      onDeliveryFailureRecorded,
    );
  } else {
    result = await applyProjectionEvent(
      db,
      "daemon",
      event,
      async (tx, context) => {
        if (context.epochChanged) {
          await tx.execute({
            sql: `UPDATE runtime_descriptors
                  SET status = 'stopped', updated_at = ?
                  WHERE lower(status) NOT IN ('stopped', 'offline')`,
            args: [event.occurredAt],
          });
        }
        if (context.alreadyAppliedStable) return;
        if (
          context.replayedFromPriorEpoch
          && event.kind === "delivery.settled"
          && (await isAlreadyAppliedStableCanonicalEvent(tx, event))
        ) {
          return;
        }
        if (durableTopic) {
          await insertDurableEvent(tx, { ...event, topic: durableTopic });
        }
        await materialize(tx, event, recordAfterCommitObligation, onDeliveryFailureRecorded);
      },
      {
        ...options,
        isAlreadyAppliedStableEvent: async (tx) =>
          options?.isAlreadyAppliedStableEvent
            ? options.isAlreadyAppliedStableEvent(tx)
            : isAlreadyAppliedStableCanonicalEvent(tx, event),
      },
    );
  }
  if (result === "applied" && event.kind === "message.accepted") notifyTransportOutbox();
  if (result === "applied" && (event.kind === "delivery.settled" || wakeDeliveryFailures)) {
    wakePeerDeliveryFailures();
  }
  return result;
}

async function applyClassAWithoutEventLog(
  db: Client,
  source: string,
  event: CanonicalProjectionEvent,
  options?: ApplyCanonicalProjectionOptions,
): Promise<"applied" | "duplicate"> {
  const tx = await db.transaction("write");
  try {
    const cursor = await tx.execute({
      sql: "SELECT daemon_epoch, through_seq FROM projection_cursors WHERE source = ? LIMIT 1",
      args: [source],
    });
    const cursorRow = cursor.rows[0];
    const previousEpoch = cursorRow?.daemon_epoch;
    const previousSeq =
      cursorRow?.through_seq !== undefined && cursorRow?.through_seq !== null
        ? Number(cursorRow.through_seq)
        : null;
    const epochChanged =
      previousEpoch !== undefined
      && previousEpoch !== null
      && String(previousEpoch) !== event.daemonEpoch;

    if (await isRetiredProjectionEpoch(tx, source, event.daemonEpoch)) {
      const retiredContext = { epochChanged: false, replayedFromPriorEpoch: true, retiredEpoch: true };
      options?.onContext?.(retiredContext);
      await tx.rollback();
      return "duplicate";
    }
    if (!epochChanged && previousSeq !== null && event.seq <= previousSeq) {
      const dupContext = { epochChanged: false, replayedFromPriorEpoch: false, retiredEpoch: false };
      options?.onContext?.(dupContext);
      options?.onBeforeCommit?.({ ...dupContext, outcome: "duplicate" });
      await tx.commit();
      return "duplicate";
    }
    if (epochChanged) {
      await tx.execute({
        sql: `UPDATE runtime_descriptors
              SET status = 'stopped', updated_at = ?
              WHERE lower(status) NOT IN ('stopped', 'offline')`,
        args: [event.occurredAt],
      });
    }
    const context = { epochChanged, replayedFromPriorEpoch: false, retiredEpoch: false };
    await materialize(tx, event, false);
    await advanceProjectionCursor(tx, source, event);
    options?.onContext?.(context);
    options?.onBeforeNewCommit?.();
    options?.onBeforeCommit?.({ ...context, outcome: "applied" });
    await tx.commit();
    return "applied";
  } catch (error) {
    try { await tx.rollback(); } catch {}
    throw error;
  }
}

async function applyDurableOnlyEvent(
  db: Client,
  source: string,
  event: CanonicalProjectionEvent,
  topic: DurableEventTopic,
  recordAfterCommitObligation: boolean,
  options?: ApplyCanonicalProjectionOptions,
  onDeliveryFailureRecorded?: () => void,
): Promise<"applied" | "duplicate"> {
  const tx = await db.transaction("write");
  try {
    const cursor = await tx.execute({
      sql: "SELECT daemon_epoch, through_seq FROM projection_cursors WHERE source = ? LIMIT 1",
      args: [source],
    });
    const cursorRow = cursor.rows[0];
    const previousEpoch = cursorRow?.daemon_epoch;
    const previousSeq =
      cursorRow?.through_seq !== undefined && cursorRow?.through_seq !== null
        ? Number(cursorRow.through_seq)
        : null;
    const epochChanged =
      previousEpoch !== undefined
      && previousEpoch !== null
      && String(previousEpoch) !== event.daemonEpoch;

    if (await isRetiredProjectionEpoch(tx, source, event.daemonEpoch)) {
      const retiredContext = { epochChanged: false, replayedFromPriorEpoch: true, retiredEpoch: true };
      options?.onContext?.(retiredContext);
      await tx.rollback();
      return "duplicate";
    }
    if (!epochChanged && previousSeq !== null && event.seq <= previousSeq) {
      const dupContext = { epochChanged: false, replayedFromPriorEpoch: false, retiredEpoch: false };
      options?.onContext?.(dupContext);
      options?.onBeforeCommit?.({ ...dupContext, outcome: "duplicate" });
      await tx.commit();
      return "duplicate";
    }

    const existing = await tx.execute({
      sql: "SELECT seq, daemon_epoch FROM durable_events WHERE event_id = ? LIMIT 1",
      args: [event.eventId],
    });
    if (existing.rows.length > 0) {
      const replayedFromPriorEpoch = String(existing.rows[0]!.daemon_epoch) !== event.daemonEpoch;
      const context = { epochChanged, replayedFromPriorEpoch, retiredEpoch: false };
      if (epochChanged) {
        await tx.execute({
          sql: `UPDATE runtime_descriptors
                SET status = 'stopped', updated_at = ?
                WHERE lower(status) NOT IN ('stopped', 'offline')`,
          args: [event.occurredAt],
        });
      }
      await advanceProjectionCursor(tx, source, event);
      options?.onContext?.(context);
      options?.onBeforeCommit?.({ ...context, outcome: "duplicate" });
      await tx.commit();
      return "duplicate";
    }

    if (await isAlreadyAppliedStableCanonicalEvent(tx, event)) {
      await insertDurableEvent(tx, { ...event, topic });
      const context = {
        epochChanged,
        replayedFromPriorEpoch: true,
        retiredEpoch: false,
        alreadyAppliedStable: true,
      };
      if (epochChanged) {
        await tx.execute({
          sql: `UPDATE runtime_descriptors
                SET status = 'stopped', updated_at = ?
                WHERE lower(status) NOT IN ('stopped', 'offline')`,
          args: [event.occurredAt],
        });
      }
      await advanceProjectionCursor(tx, source, event);
      options?.onContext?.(context);
      options?.onBeforeCommit?.({ ...context, outcome: "duplicate" });
      await tx.commit();
      return "duplicate";
    }

    await insertDurableEvent(tx, { ...event, topic });
    const context = { epochChanged, replayedFromPriorEpoch: false, retiredEpoch: false };
    if (epochChanged) {
      await tx.execute({
        sql: `UPDATE runtime_descriptors
              SET status = 'stopped', updated_at = ?
              WHERE lower(status) NOT IN ('stopped', 'offline')`,
        args: [event.occurredAt],
      });
    }
    await materialize(tx, event, recordAfterCommitObligation, onDeliveryFailureRecorded);
    await advanceProjectionCursor(tx, source, event);
    options?.onContext?.(context);
    options?.onBeforeNewCommit?.();
    options?.onBeforeCommit?.({ ...context, outcome: "applied" });
    await tx.commit();
    return "applied";
  } catch (error) {
    try { await tx.rollback(); } catch {}
    throw error;
  }
}

/** Fast path for a contiguous burst of fresh descriptors. Replays, poison and epoch
 * changes use the ordinary per-frame path, including its collision and gap handling. */
export async function commitDescriptorBurst(
  db: Client,
  events: CanonicalProjectionEvent[],
  beforeCommit: () => void,
  options?: { skipClassAProjectionEventLog?: boolean },
): Promise<boolean> {
  const tx = await db.transaction("write");
  try {
    const first = events[0]!;
    const cursor = await getProjectionCursor(tx, "daemon");
    if ((cursor && cursor.daemonEpoch !== first.daemonEpoch) || first.seq !== (cursor?.throughSeq ?? 0) + 1) {
      return false;
    }
    // Identity rows are full replacements keyed by agent. Runtime descriptors do
    // not read them. Within this transaction only the last row per agent is visible.
    const identities = new Map<string, CanonicalProjectionEvent>();
    for (const event of events) {
      if (!options?.skipClassAProjectionEventLog) {
        await insertProjectionEvent(tx, event);
      }
      if (event.kind === "identity.upserted") {
        identities.set(requiredString(objectPayload(event.payload), "agentId"), event);
      } else {
        // Runtime changes have revision, ownership and liveness ordering rules.
        await materialize(tx, event, false);
      }
    }
    for (const identity of identities.values()) await materialize(tx, identity, false);
    await advanceProjectionCursor(tx, "daemon", events.at(-1)!);
    beforeCommit();
    await tx.commit();
    return true;
  } finally {
    if (!tx.closed) await tx.rollback();
  }
}

/**
 * Purge a deleted or reconciled identity and its Gateway descriptor/membership rows while
 * retaining historical bus messages, delivery outcomes, and notifications.
 */
export async function purgeIdentityProjectionRows(
  tx: Transaction,
  agentId: string,
): Promise<void> {
  await tx.execute({
    sql: "DELETE FROM runtime_descriptors WHERE agent_id = ?",
    args: [agentId],
  });
  await tx.execute({
    sql: "DELETE FROM agent_metadata WHERE agent_id = ?",
    args: [agentId],
  });
  await tx.execute({
    sql: "DELETE FROM thread_members WHERE agent_id = ?",
    args: [agentId],
  });
  await tx.execute({
    sql: "DELETE FROM topic_subscriptions WHERE agent_id = ?",
    args: [agentId],
  });
  await tx.execute({
    sql: "DELETE FROM identities WHERE agent_id = ?",
    args: [agentId],
  });
}

async function materialize(
  tx: Transaction,
  event: CanonicalProjectionEvent,
  recordAfterCommitObligation: boolean,
  onPeerFailureEnqueued?: () => void,
): Promise<void> {
  const payload = objectPayload(event.payload);
  switch (event.kind) {
    case "identity.upserted": {
      const agentId = requiredString(payload, "agentId");
      await tx.execute({
        sql: `INSERT INTO identities
              (agent_id, name, owner, role, tier, metadata_json, updated_at)
              VALUES (?, ?, ?, ?, ?, ?, ?)
              ON CONFLICT(agent_id) DO UPDATE SET
                name = excluded.name, owner = excluded.owner, role = excluded.role,
                tier = excluded.tier, metadata_json = excluded.metadata_json,
                updated_at = excluded.updated_at`,
        args: [
          agentId,
          optionalString(payload.name),
          optionalString(payload.owner),
          optionalString(payload.role),
          optionalString(payload.tier),
          JSON.stringify(payload),
          event.occurredAt,
        ],
      });
      if (isPlainObject(payload.agentMetadata)) {
        const revision = optionalNonNegativeInteger(payload.metadataRevision) ?? 0;
        await upsertAgentMetadata(tx, agentId, payload.agentMetadata, revision, event.occurredAt);
      }
      const projectedKind = optionalString(payload.kind)?.toLowerCase();
      const projectedRole = optionalString(payload.role)?.toLowerCase();
      if (
        (agentId.startsWith("h_") || projectedKind === "human" || projectedKind === "local.human")
        && projectedRole === "owner"
      ) {
        // Idempotently bind legacy pre-upgrade owner/operator DM rows to the durable human owner id.
        await tx.execute({
          sql: `UPDATE bus_messages
                SET to_agent_id = ?
                WHERE kind = 'dm' AND to_agent_id IS NULL
                  AND (
                    lower(to_name) = 'operator'
                    OR (
                      from_name = 'peer.delivery.failure'
                      AND from_agent_id IS NULL
                      AND json_extract(provenance_json, '$.kind') = 'notification'
                      AND json_extract(provenance_json, '$.locality') = 'trusted'
                    )
                  )`,
          args: [agentId],
        });
        await tx.execute({
          sql: `UPDATE bus_messages
                SET from_agent_id = ?
                WHERE kind = 'dm' AND from_agent_id IS NULL
                  AND json_extract(provenance_json, '$.kind') = 'human'
                  AND (
                    json_extract(provenance_json, '$.locality') = 'local'
                    OR json_extract(provenance_json, '$.access') = 'owner'
                  )`,
          args: [agentId],
        });
      }
      return;
    }
    case "identity.metadata.updated": {
      const agentId = requiredString(payload, "agentId");
      const metadata = isPlainObject(payload.metadata) ? payload.metadata : objectOrEmpty(payload.metadata);
      const revision = requiredNonNegativeInteger(payload, "revision");
      await upsertAgentMetadata(tx, agentId, metadata, revision, event.occurredAt);
      return;
    }
    case "identity.removed": {
      const agentId = requiredString(payload, "agentId");
      // Identity deletion retires every retained runtime for that exact owner.
      // Keep message history; a stop/eviction is deliberately not an identity delete.
      await purgeIdentityProjectionRows(tx, agentId);
      return;
    }
    case "identity.lifecycle": {
      const agentId = requiredString(payload, "agentId");
      const action = optionalString(payload.action) ?? "upsert";
      if (action === "delete" || action === "removed") {
        await purgeIdentityProjectionRows(tx, agentId);
        return;
      }
      if (action === "metadata" || action === "metadata.updated") {
        const metadata = isPlainObject(payload.metadata) ? payload.metadata : objectOrEmpty(payload.metadata);
        const revision = optionalNonNegativeInteger(payload.revision) ?? 0;
        await upsertAgentMetadata(tx, agentId, metadata, revision, event.occurredAt);
        return;
      }
      if (optionalString(payload.name) || isPlainObject(payload.agentMetadata) || isPlainObject(payload.metadata)) {
        await tx.execute({
          sql: `INSERT INTO identities
                (agent_id, name, owner, role, tier, metadata_json, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(agent_id) DO UPDATE SET
                  name = COALESCE(excluded.name, identities.name),
                  owner = COALESCE(excluded.owner, identities.owner),
                  role = COALESCE(excluded.role, identities.role),
                  tier = COALESCE(excluded.tier, identities.tier),
                  metadata_json = excluded.metadata_json,
                  updated_at = excluded.updated_at`,
          args: [
            agentId,
            optionalString(payload.name),
            optionalString(payload.owner),
            optionalString(payload.role),
            optionalString(payload.tier),
            JSON.stringify(payload),
            event.occurredAt,
          ],
        });
      }
      if (isPlainObject(payload.agentMetadata)) {
        const revision = optionalNonNegativeInteger(payload.metadataRevision) ?? 0;
        await upsertAgentMetadata(tx, agentId, payload.agentMetadata, revision, event.occurredAt);
      }
      const projectedKind = optionalString(payload.kind)?.toLowerCase();
      const projectedRole = optionalString(payload.role)?.toLowerCase();
      if (
        (agentId.startsWith("h_") || projectedKind === "human" || projectedKind === "local.human")
        && projectedRole === "owner"
      ) {
        // Idempotently bind legacy pre-upgrade owner/operator DM rows to the durable human owner id.
        await tx.execute({
          sql: `UPDATE bus_messages
                SET to_agent_id = ?
                WHERE kind = 'dm' AND to_agent_id IS NULL
                  AND (
                    lower(to_name) = 'operator'
                    OR (
                      from_name = 'peer.delivery.failure'
                      AND from_agent_id IS NULL
                      AND json_extract(provenance_json, '$.kind') = 'notification'
                      AND json_extract(provenance_json, '$.locality') = 'trusted'
                    )
                  )`,
          args: [agentId],
        });
        await tx.execute({
          sql: `UPDATE bus_messages
                SET from_agent_id = ?
                WHERE kind = 'dm' AND from_agent_id IS NULL
                  AND json_extract(provenance_json, '$.kind') = 'human'
                  AND (
                    json_extract(provenance_json, '$.locality') = 'local'
                    OR json_extract(provenance_json, '$.access') = 'owner'
                  )`,
          args: [agentId],
        });
      }
      return;
    }
    case "grant.audit": {
      const actor = optionalString(payload.actor) ?? optionalString(payload.agentId) ?? "daemon";
      const revision = optionalNonNegativeInteger(payload.revision) ?? 0;
      const docJson = JSON.stringify(payload.doc ?? payload.grant ?? payload);
      const changesJson = JSON.stringify(payload.changes ?? payload);
      await tx.execute({
        sql: `INSERT INTO mcp_acl_audit (revision, actor, at, doc_json, changes_json)
              VALUES (?, ?, ?, ?, ?)`,
        args: [revision, actor, optionalNumber(payload.at) ?? event.occurredAt, docJson, changesJson],
      });
      return;
    }
    case "runtime.upserted": {
      const runtimeId = requiredString(payload, "runtimeId");
      const agentId = requiredString(payload, "agentId");
      const transport = optionalString(payload.transport);
      const report = payload.modelReport == null ? undefined : parseRuntimeModelReport(payload.modelReport);
      const supervision = payload.supervisionReport == null ? undefined : parseRuntimeSupervisionReport(payload.supervisionReport);
      const previous = (await tx.execute({
        sql: "SELECT agent_id, session_id, started_at, model_report_revision, model_report_json, supervision_revision, supervision_report_json FROM runtime_descriptors WHERE runtime_id = ?",
        args: [runtimeId],
      })).rows[0];
      if (previous) {
        const stored = readStoredModelReport(previous.model_report_revision, previous.model_report_json);
        const storedSupervision = readStoredSupervisionReport(previous.supervision_revision, previous.supervision_report_json);
        if (storedSupervision && supervision && supervision.revision < storedSupervision.revision) return;
        if (storedSupervision && previous.agent_id !== agentId && (!supervision || supervision.revision <= storedSupervision.revision)) return;
        // A captured full runtime body with an older report is obsolete too: accepting its
        // liveness could revive a stopped runtime while retaining the newer inactive report.
        // Equal-revision same-owner status writes and absent-report legacy frames retain their
        // stream semantics. Never attach NEW evidence to an OLD agent label.
        if (stored && report && report.reportRevision < stored.reportRevision) return;
        if (stored && previous.agent_id !== agentId && (!report || report.reportRevision <= stored.reportRevision)) return;
      }
      const sessionId = optionalString(payload.sessionId) ?? runtimeId;
      const explicitStartedAt =
        typeof payload.startedAt === "number" && Number.isFinite(payload.startedAt) && payload.startedAt > 0
          ? payload.startedAt
          : undefined;
      const prevStartedAt =
        previous?.started_at !== null && previous?.started_at !== undefined
          ? Number(previous.started_at)
          : undefined;
      const validPrevStartedAt =
        prevStartedAt !== undefined && Number.isFinite(prevStartedAt) && prevStartedAt > 0
          ? prevStartedAt
          : undefined;
      const sameOwnerSession =
        previous !== undefined
        && String(previous.agent_id) === agentId
        && (optionalString(previous.session_id) ?? runtimeId) === sessionId;
      // Persist explicit canonical startedAt; otherwise preserve durable started_at on same-session
      // updates, and only fall back to occurredAt on initial creation / new session_id. Legacy
      // pre-migration rows without started_at keep NULL rather than fabricating a start from today.
      const startedAt: number | null =
        explicitStartedAt !== undefined
          ? explicitStartedAt
          : sameOwnerSession
            ? (validPrevStartedAt ?? null)
            : event.occurredAt;
      const mode = optionalString(payload.mode)
        ?? (transport === "pty" || transport === "codex-appserver" || transport === "opencode-plugin"
          ? "headed"
          : "headless");
      const projectedTransport = canonicalProjectedTransport(
        mode,
        transport,
        optionalString(payload.backend),
      );
      await tx.execute({
        sql: `INSERT INTO runtime_descriptors
              (runtime_id, agent_id, session_id, harness, mode, backend, cwd,
               native_resume_key, status, started_at, updated_at)
              VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
              ON CONFLICT(runtime_id) DO UPDATE SET
                agent_id = excluded.agent_id, session_id = excluded.session_id,
                harness = excluded.harness, mode = excluded.mode, backend = excluded.backend,
                cwd = excluded.cwd, native_resume_key = excluded.native_resume_key,
                status = excluded.status, started_at = excluded.started_at, updated_at = excluded.updated_at`,
        args: [
          runtimeId,
          agentId,
          sessionId,
          optionalString(payload.harness) ?? "unknown",
          mode,
          projectedTransport,
          optionalString(payload.cwd),
          optionalString(payload.nativeResumeKey),
          payload.active === false ? "stopped" : optionalString(payload.presence) ?? "online",
          startedAt,
          event.occurredAt,
        ],
      });
      if (report) {
        await tx.execute({
          sql: `UPDATE runtime_descriptors SET model_report_revision = ?, model_report_json = ?
                WHERE runtime_id = ? AND agent_id = ? AND model_report_revision < ?`,
          args: [report.reportRevision, JSON.stringify(report), runtimeId, agentId, report.reportRevision],
        });
      }
      if (supervision) {
        await tx.execute({
          sql: `UPDATE runtime_descriptors SET supervision_revision = ?, supervision_report_json = ?
                WHERE runtime_id = ? AND agent_id = ? AND supervision_revision < ?`,
          args: [supervision.revision, JSON.stringify(supervision), runtimeId, agentId, supervision.revision],
        });
      }
      return;
    }
    case "runtime.supervision.changed": {
      const { agentId, runtimeId, supervisionReport: report } = parseRuntimeSupervisionChange(payload);
      // Report-only effects may describe stopped/backoff/capped runtimes. They
      // never create a runtime, relabel its owner, or assert native liveness.
      await tx.execute({
        sql: `UPDATE runtime_descriptors SET supervision_revision = ?, supervision_report_json = ?
              WHERE runtime_id = ? AND agent_id = ? AND supervision_revision < ?`,
        args: [report.revision, JSON.stringify(report), runtimeId, agentId, report.revision],
      });
      return;
    }
    case "runtime.stopped": {
      await tx.execute({
        sql: "UPDATE runtime_descriptors SET status = 'stopped', updated_at = ? WHERE runtime_id = ?",
        args: [event.occurredAt, requiredString(payload, "runtimeId")],
      });
      return;
    }
    case "presence.changed": {
      await tx.execute({
        sql: "UPDATE runtime_descriptors SET status = ?, updated_at = ? WHERE runtime_id = ?",
        args: [
          optionalString(payload.presence) ?? "unknown",
          event.occurredAt,
          requiredString(payload, "runtimeId"),
        ],
      });
      return;
    }
    case "runtime.subagents.changed": {
      requiredString(payload, "runtimeId");
      requiredString(payload, "agentId");
      return;
    }
    case "thread.declared": {
      const threadId = requiredString(payload, "threadId");
      if (payload.deleted === true) {
        await tx.execute({ sql: "DELETE FROM thread_members WHERE thread_id = ?", args: [threadId] });
        await tx.execute({ sql: "DELETE FROM threads WHERE thread_id = ?", args: [threadId] });
        return;
      }
      await tx.execute({
        sql: `INSERT INTO threads (thread_id, name, archived_at, created_at, updated_at)
              VALUES (?, ?, ?, ?, ?)
              ON CONFLICT(thread_id) DO UPDATE SET name = excluded.name,
                archived_at = excluded.archived_at, updated_at = excluded.updated_at`,
        args: [
          threadId,
          requiredString(payload, "name"),
          optionalNumber(payload.archivedAt),
          optionalNumber(payload.createdAt) ?? event.occurredAt,
          event.occurredAt,
        ],
      });
      return;
    }
    case "thread.membership.changed": {
      const threadId = requiredString(payload, "threadId");
      const members = Array.isArray(payload.members) ? payload.members : [];
      await tx.execute({ sql: "DELETE FROM thread_members WHERE thread_id = ?", args: [threadId] });
      for (const raw of members) {
        const member = typeof raw === "string" ? { name: raw } : objectPayload(raw);
        const agentId = optionalString(member.agentId) ?? `legacy-name:${requiredString(member, "name")}`;
        await tx.execute({
          sql: `INSERT INTO thread_members (thread_id, agent_id, joined_at, left_at)
                VALUES (?, ?, ?, NULL)`,
          args: [threadId, agentId, event.occurredAt],
        });
      }
      return;
    }
    case "topic.declared": {
      await tx.execute({
        sql: `INSERT INTO topics (topic, created_at, updated_at) VALUES (?, ?, ?)
              ON CONFLICT(topic) DO UPDATE SET updated_at = excluded.updated_at`,
        args: [
          requiredString(payload, "topic"),
          optionalNumber(payload.createdAt) ?? event.occurredAt,
          event.occurredAt,
        ],
      });
      return;
    }
    case "topic.subscription.changed": {
      const topic = requiredString(payload, "topic");
      await tx.execute({ sql: "DELETE FROM topic_subscriptions WHERE topic = ?", args: [topic] });
      for (const raw of Array.isArray(payload.subscribers) ? payload.subscribers : []) {
        const subscriber = objectPayload(raw);
        await tx.execute({
          sql: `INSERT INTO topic_subscriptions
                (topic, agent_id, group_name, cursor, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?)`,
          args: [
            topic,
            optionalString(subscriber.agentId),
            optionalString(subscriber.group),
            subscriber.cursor === undefined ? null : String(subscriber.cursor),
            optionalNumber(subscriber.subscribedAt) ?? event.occurredAt,
            event.occurredAt,
          ],
        });
      }
      return;
    }
    case "message.accepted": {
      const provenance = objectPayload(payload.provenance ?? {});
      if (payload.project !== undefined) provenance.project = payload.project;
      const metadata = objectOrEmpty(payload.metadata);
      if (payload.autoReply === true && metadata.auto_reply === undefined) {
        metadata.auto_reply = true;
      }
      const inserted = await tx.execute({
        sql: `INSERT OR IGNORE INTO bus_messages
              (message_id, kind, from_name, from_agent_id, to_name, to_agent_id,
               thread_id, topic, summary, body, provenance_json, metadata_json,
               mention_json, created_at)
              VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
        args: [
          requiredString(payload, "messageId"),
          requiredString(payload, "scope"),
          optionalString(payload.fromName),
          optionalString(payload.fromAgentId),
          optionalString(payload.toName),
          optionalString(payload.toAgentId),
          optionalString(payload.threadId),
          optionalString(payload.topic),
          optionalString(payload.summary),
          requiredString(payload, "body"),
          JSON.stringify(provenance),
          JSON.stringify(metadata),
          JSON.stringify(stringArray(payload.mention)),
          optionalNumber(payload.createdAt) ?? event.occurredAt,
        ],
      });
      if (inserted.rowsAffected > 0) {
        const messageId = requiredString(payload, "messageId");
        const createdAt = optionalNumber(payload.createdAt) ?? event.occurredAt;
        if (await reconcilePendingDeliveryFailureForMessage(tx, messageId, createdAt)) {
          onPeerFailureEnqueued?.();
        }
        await enqueueObligationsForMessage(tx, {
          messageId,
          kind: requiredString(payload, "scope"),
          toName: optionalString(payload.toName) ?? undefined,
          threadId: optionalString(payload.threadId) ?? undefined,
          body: requiredString(payload, "body"),
          createdAt,
        });
        if (recordAfterCommitObligation) {
          await enqueueAfterCommitObligation(tx, event, messageId, createdAt);
        }
      }
      return;
    }
    case "delivery.settled": {
      const messageId = requiredString(payload, "messageId");
      const recipientSessionId = optionalString(payload.recipientSessionId);
      const recipientAgentId = optionalString(payload.recipientAgentId)
        ?? (recipientSessionId ? `session:${recipientSessionId}` : undefined);
      if (!recipientAgentId) throw new Error("delivery settlement requires recipient identity");
      await tx.execute({
        sql: `INSERT INTO delivery_outcomes
              (message_id, recipient_agent_id, recipient_session_id, state, error_json,
               attempted_at, settled_at, last_event_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
              ON CONFLICT(message_id, recipient_agent_id) DO UPDATE SET
                recipient_session_id = excluded.recipient_session_id,
                state = excluded.state, error_json = excluded.error_json,
                attempted_at = excluded.attempted_at, settled_at = excluded.settled_at,
                last_event_id = excluded.last_event_id`,
        args: [
          messageId,
          recipientAgentId,
          recipientSessionId,
          requiredString(payload, "state"),
          deliveryErrorJson(payload),
          event.occurredAt,
          deliverySettledAt(payload, event.occurredAt),
          event.eventId,
        ],
      });
      await enqueuePeerDeliveryFailure(tx, payload, event.occurredAt);
      return;
    }
    case "notification.emitted": {
      const messageId = requiredString(payload, "messageId");
      const provenance = objectPayload(payload.provenance ?? {});
      const target = payload.threadId
        ? { kind: "thread", threadId: payload.threadId }
        : payload.topic
          ? { kind: "topic", topic: payload.topic }
          : payload.toAgentId
            ? { kind: "agent", agentId: payload.toAgentId }
            : { kind: "name", name: payload.toName };
      await tx.execute({
        sql: `INSERT OR IGNORE INTO notifications
              (notification_id, message_id, source, target_json, summary, body, created_at)
              VALUES (?, ?, ?, ?, ?, ?, ?)`,
        args: [
          messageId,
          messageId,
          optionalString(provenance.from) ?? optionalString(payload.fromName),
          JSON.stringify(target),
          optionalString(payload.summary),
          requiredString(payload, "body"),
          optionalNumber(payload.createdAt) ?? event.occurredAt,
        ],
      });
      return;
    }
    default:
      throw new Error(`unsupported projection kind ${String(event.kind)}`);
  }
}

function objectOrEmpty(value: unknown): Record<string, unknown> {
  return value && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : {};
}

function stringArray(value: unknown): string[] {
  return Array.isArray(value) ? value.filter((entry): entry is string => typeof entry === "string") : [];
}

function objectPayload(value: unknown): Record<string, unknown> {
  if (!value || typeof value !== "object" || Array.isArray(value)) {
    throw new Error("projection payload must be an object");
  }
  return value as Record<string, unknown>;
}

function requiredString(payload: Record<string, unknown>, key: string): string {
  const value = payload[key];
  if (typeof value !== "string" || value.length === 0) {
    throw new Error(`projection payload requires ${key}`);
  }
  return value;
}

function optionalString(value: unknown): string | null {
  return typeof value === "string" && value.length > 0 ? value : null;
}

/** Resolve the projected runtime transport stored in `runtime_descriptors.backend`.
 *  `payload.transport` is the runtime transport (`"pty"`, `"acp"`, `"codex-appserver"`,
 *  `"opencode-plugin"`), whereas `payload.backend` comes from `identity_sessions.backend`
 *  (viewer multiplexer such as `"mux"` or legacy `"tmux"`). Prefer `transport`, and map
 *  headed viewer backends (`"mux"` / `"tmux"`) onto `"pty"` so adopted headed agents keep
 *  their terminal capability across daemon restarts. */
function canonicalProjectedTransport(
  mode: string,
  transport: string | null,
  backend: string | null,
): string | null {
  const chosen = transport ?? backend;
  if (mode === "headed" && (chosen === "mux" || chosen === "tmux")) {
    return "pty";
  }
  return chosen;
}

function optionalNumber(value: unknown): number | null {
  return typeof value === "number" && Number.isFinite(value) ? value : null;
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function deliveryErrorJson(payload: Record<string, unknown>): string {
  return JSON.stringify({
    code: optionalString(payload.errorCode),
    reason: optionalString(payload.errorReason),
    details: payload.errorDetails,
  });
}

function deliverySettledAt(payload: Record<string, unknown>, occurredAt: number): number {
  return (
    optionalNumber(payload.ackedAt)
    ?? optionalNumber(payload.deliveredAt)
    ?? optionalNumber(payload.failedAt)
    ?? occurredAt
  );
}

function deliveryStatePhaseRank(state: string): number | null {
  switch (state) {
    case "pending":
      return 0;
    case "injecting":
      return 1;
    case "failed":
    case "dead_letter":
    case "unknown":
      return 2;
    case "delivered":
      return 3;
    case "acked":
      return 4;
    default:
      return null;
  }
}

function parseDeliveryAttemptIdentity(
  eventId: string,
): { inFlightId: string; attemptCount: number } | null {
  const match = /^delivery:(.+):(\d+):([^:]+)$/.exec(eventId);
  if (!match) return null;
  const attemptCount = Number(match[2]);
  if (!Number.isSafeInteger(attemptCount) || attemptCount < 0) return null;
  return { inFlightId: match[1]!, attemptCount };
}

async function isAlreadyAppliedStableCanonicalEvent(
  tx: Transaction,
  event: CanonicalProjectionEvent,
): Promise<boolean> {
  if (!isPlainObject(event.payload)) return false;
  const payload = event.payload;
  if (event.kind === "message.accepted") {
    const messageId = optionalString(payload.messageId);
    if (!messageId) return false;
    const existing = await tx.execute({
      sql: "SELECT 1 FROM bus_messages WHERE message_id = ? LIMIT 1",
      args: [messageId],
    });
    return existing.rows.length > 0;
  }
  if (event.kind === "notification.emitted") {
    const messageId = optionalString(payload.messageId);
    if (!messageId) return false;
    const existing = await tx.execute({
      sql: "SELECT 1 FROM notifications WHERE notification_id = ? LIMIT 1",
      args: [messageId],
    });
    return existing.rows.length > 0;
  }
  if (event.kind === "delivery.settled") {
    const messageId = optionalString(payload.messageId);
    const recipientSessionId = optionalString(payload.recipientSessionId);
    const recipientAgentId = optionalString(payload.recipientAgentId)
      ?? (recipientSessionId ? `session:${recipientSessionId}` : null);
    const state = optionalString(payload.state);
    if (!messageId || !recipientAgentId || !state) return false;
    const eventSettledAt = deliverySettledAt(payload, event.occurredAt);
    const incomingErrorJson = deliveryErrorJson(payload);
    const existing = await tx.execute({
      sql: `SELECT state, settled_at, error_json, last_event_id
            FROM delivery_outcomes
            WHERE message_id = ? AND recipient_agent_id = ?
            LIMIT 1`,
      args: [messageId, recipientAgentId],
    });
    const row = existing.rows[0];
    if (!row) return false;
    const existingLastEventId =
      row.last_event_id === null || row.last_event_id === undefined
        ? null
        : String(row.last_event_id);
    if (existingLastEventId !== null && existingLastEventId === event.eventId) {
      return true;
    }
    const existingSettledAt =
      row.settled_at === null || row.settled_at === undefined ? null : Number(row.settled_at);
    if (existingSettledAt !== null && Number.isFinite(existingSettledAt)) {
      if (existingSettledAt > eventSettledAt) {
        return true;
      }
      if (existingSettledAt < eventSettledAt) {
        return false;
      }
      if (existingLastEventId !== null) {
        const existingIdentity = parseDeliveryAttemptIdentity(existingLastEventId);
        const incomingIdentity = parseDeliveryAttemptIdentity(event.eventId);
        if (
          existingIdentity
          && incomingIdentity
          && existingIdentity.inFlightId === incomingIdentity.inFlightId
        ) {
          if (incomingIdentity.attemptCount < existingIdentity.attemptCount) {
            return true;
          }
          if (incomingIdentity.attemptCount > existingIdentity.attemptCount) {
            return false;
          }
          const existingPhase = deliveryStatePhaseRank(String(row.state));
          const incomingPhase = deliveryStatePhaseRank(state);
          if (existingPhase !== null && incomingPhase !== null) {
            if (incomingPhase > existingPhase) {
              return false;
            }
            if (incomingPhase < existingPhase) {
              return true;
            }
          }
        }
      } else {
        if (String(row.state) === "delivered" && state === "acked") {
          return false;
        }
        if (String(row.state) === "acked" && state === "delivered") {
          return true;
        }
      }
      return String(row.state) === state && String(row.error_json ?? "") === incomingErrorJson;
    }
    return false;
  }
  return false;
}

function optionalNonNegativeInteger(value: unknown): number | null {
  return typeof value === "number" && Number.isInteger(value) && value >= 0 ? value : null;
}

function requiredNonNegativeInteger(payload: Record<string, unknown>, key: string): number {
  const parsed = optionalNonNegativeInteger(payload[key]);
  if (parsed === null) {
    throw new Error(`projection payload requires non-negative integer ${key}`);
  }
  return parsed;
}

async function upsertAgentMetadata(
  tx: Transaction,
  agentId: string,
  metadata: Record<string, unknown>,
  revision: number,
  updatedAt: number,
): Promise<void> {
  // A role change is ACL-relevant (MCP ACL `role:` subjects): audit it before the row moves.
  const roleAudit = await agentRoleChangeAuditStatement(tx, agentId, metadata, revision, updatedAt);
  if (roleAudit) await tx.execute(roleAudit);
  await tx.execute({
    sql: `INSERT INTO agent_metadata (agent_id, metadata_json, revision, updated_at)
          VALUES (?, ?, ?, ?)
          ON CONFLICT(agent_id) DO UPDATE SET
            metadata_json = excluded.metadata_json,
            revision = excluded.revision,
            updated_at = excluded.updated_at
          WHERE excluded.revision >= agent_metadata.revision`,
    args: [agentId, JSON.stringify(metadata), revision, updatedAt],
  });
}
