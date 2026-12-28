import type { Client, InStatement, Transaction } from "@libsql/client";
import {
  enqueuePeerDeliveryFailure,
  reconcilePendingDeliveryFailureForMessage,
  wakePeerDeliveryFailures,
} from "../peer/deliveryFailure";
import { parseRuntimeModelReport } from "./modelReport";
import { parseRuntimeSupervisionChange, parseRuntimeSupervisionReport } from "./supervisionReport";
import type {
  ApplyProjectionEventOptions,
  GatewayProjectionRecord,
} from "../store/repos/events";

export interface ProjectionCursor {
  source: string;
  daemonEpoch: string;
  throughSeq: number;
  lastEventId: string;
  updatedAt: number;
}
import {
  enqueueObligationsForMessage,
  notifyTransportOutbox,
} from "../transport/outbox";
import { recordDeveloperMessageEvents } from "../agui/gatewayDeveloperEvents";
import { durableTopicForKind } from "../store/repos/durableEvents";
import { agentRoleChangeAuditStatement } from "../mcp/acl";
import { getBoundGatewayStreamDb, type GatewayStreamDb } from "../store/streamDb";

/**
 * Thrown strictly when a projection event frame/payload violates the canonical event schema.
 * Only `ProjectionPayloadError` may be quarantined by `GatewayProjectionConsumer`; storage,
 * plugin-db rate limit, IPC, and missing-table failures are never quarantined or ACKed away.
 */
export class ProjectionPayloadError extends Error {
  constructor(message: string, opts?: { cause?: unknown }) {
    super(message, opts);
    this.name = "ProjectionPayloadError";
  }
}

export interface ApplyCanonicalProjectionOptions extends ApplyProjectionEventOptions {
  /** Retained for signature compatibility; post-commit obligations are tracked in memory. */
  recordAfterCommitObligation?: boolean;
  /** Retained for signature compatibility; Class A churn is never persisted to SQLite. */
  skipClassAProjectionEventLog?: boolean;
  /** Retained for signature compatibility; durable facts are owned authoritatively in nexus.db. */
  skipLegacyProjectionEventLog?: boolean;
  /** Optional Gateway-owned `stream.db` handle for metadata-only developer message events. */
  streamDb?: GatewayStreamDb;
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

export interface InMemoryProjectionGapRecord {
  daemonEpoch: string;
  afterSeq: number | null;
  throughSeq: number | null;
  reason: string;
  recordedAt: number;
}

export interface InMemoryProjectionQuarantineRecord {
  eventId: string;
  daemonEpoch: string | null;
  seq: number | null;
  frameJson: string;
  error: string;
  quarantinedAt: number;
}

const MAX_APPLIED_EVENT_IDS = 8_192;
const MAX_APPLIED_MESSAGE_IDS = 8_192;
const MAX_APPLIED_DELIVERY_KEYS = 8_192;
const MAX_RECORDED_GAPS = 256;
const MAX_RECORDED_QUARANTINE = 256;

interface AppliedDeliveryWitness {
  state: string;
  attempt?: number;
  settledAt: number;
  errorJson: string;
  lastEventId: string;
}

interface ProjectionClientState {
  cursors: Map<string, ProjectionCursor>;
  retiredEpochs: Map<string, Set<string>>;
  appliedEventEpochs: Map<string, string>;
  appliedMessageIds: Set<string>;
  appliedDelivery: Map<string, AppliedDeliveryWitness>;
  gaps: InMemoryProjectionGapRecord[];
  quarantine: Map<string, InMemoryProjectionQuarantineRecord>;
}

export const PROJECTION_RAW_CLIENT = Symbol.for("nexus.gateway.projectionRawClient");

const clientStates = new WeakMap<Client, ProjectionClientState>();

function unwrapClient(db: Client): Client {
  let current: unknown = db;
  const seen = new Set<unknown>();
  while (
    current
    && typeof current === "object"
    && PROJECTION_RAW_CLIENT in current
    && !seen.has(current)
  ) {
    seen.add(current);
    const inner = (current as Record<symbol, unknown>)[PROJECTION_RAW_CLIENT];
    if (!inner || typeof inner !== "object") break;
    current = inner;
  }
  return current as Client;
}

function stateForClient(db: Client): ProjectionClientState {
  const key = unwrapClient(db);
  let state = clientStates.get(key);
  if (!state) {
    state = {
      cursors: new Map(),
      retiredEpochs: new Map(),
      appliedEventEpochs: new Map(),
      appliedMessageIds: new Set(),
      appliedDelivery: new Map(),
      gaps: [],
      quarantine: new Map(),
    };
    clientStates.set(key, state);
  }
  return state;
}

function recordBoundedMap<K, V>(map: Map<K, V>, key: K, value: V, maxSize: number): void {
  if (map.has(key)) map.delete(key);
  map.set(key, value);
  while (map.size > maxSize) {
    const oldest = map.keys().next().value;
    if (oldest === undefined) break;
    map.delete(oldest);
  }
}

function recordBoundedSet<T>(set: Set<T>, value: T, maxSize: number): void {
  if (set.has(value)) set.delete(value);
  set.add(value);
  while (set.size > maxSize) {
    const oldest = set.values().next().value;
    if (oldest === undefined) break;
    set.delete(oldest);
  }
}

export function getInMemoryProjectionCursor(
  db: Client,
  source: string,
): ProjectionCursor | undefined {
  const cursor = stateForClient(db).cursors.get(source);
  return cursor ? { ...cursor } : undefined;
}

/** Authoritative durable projection cursor stored in Gateway-owned `gateway_projection_cursors`. */
export async function readDurableProjectionCursor(
  db: Client,
  source: string,
): Promise<ProjectionCursor | undefined> {
  const result = await db.execute({
    sql: `SELECT daemon_epoch, last_seq, updated_at
          FROM gateway_projection_cursors
          WHERE consumer_id = ? LIMIT 1`,
    args: [source],
  });
  const row = result.rows[0];
  if (!row) return undefined;
  const cursor: ProjectionCursor = {
    source,
    daemonEpoch: String(row.daemon_epoch),
    throughSeq: Number(row.last_seq),
    lastEventId: stateForClient(db).cursors.get(source)?.lastEventId ?? "",
    updatedAt: Number(row.updated_at),
  };
  stateForClient(db).cursors.set(source, cursor);
  return { ...cursor };
}

function retiredEpochConsumerId(source: string, daemonEpoch: string): string {
  return `${source}:retired:${daemonEpoch}`;
}

export async function isRetiredDurableProjectionEpoch(
  db: Client,
  source: string,
  daemonEpoch: string,
): Promise<boolean> {
  if (stateForClient(db).retiredEpochs.get(source)?.has(daemonEpoch)) {
    return true;
  }
  const result = await db.execute({
    sql: "SELECT 1 FROM gateway_projection_cursors WHERE consumer_id = ? LIMIT 1",
    args: [retiredEpochConsumerId(source, daemonEpoch)],
  });
  if (result.rows.length > 0) {
    const state = stateForClient(db);
    let retired = state.retiredEpochs.get(source);
    if (!retired) {
      retired = new Set();
      state.retiredEpochs.set(source, retired);
    }
    retired.add(daemonEpoch);
    return true;
  }
  return false;
}

export function isRetiredInMemoryProjectionEpoch(
  db: Client,
  source: string,
  daemonEpoch: string,
): boolean {
  return stateForClient(db).retiredEpochs.get(source)?.has(daemonEpoch) ?? false;
}

function buildDurableCursorWriteStatements(
  source: string,
  previous: ProjectionCursor | undefined,
  event: Pick<GatewayProjectionRecord, "daemonEpoch" | "seq" | "eventId" | "occurredAt">,
  now: number,
): InStatement[] {
  const stmts: InStatement[] = [];
  if (previous && previous.daemonEpoch !== event.daemonEpoch) {
    stmts.push({
      sql: `INSERT INTO gateway_projection_cursors (consumer_id, daemon_epoch, last_seq, updated_at)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(consumer_id) DO UPDATE SET
              daemon_epoch = excluded.daemon_epoch,
              last_seq = excluded.last_seq,
              updated_at = excluded.updated_at`,
      args: [
        retiredEpochConsumerId(source, previous.daemonEpoch),
        previous.daemonEpoch,
        previous.throughSeq,
        now,
      ],
    });
  }
  stmts.push({
    sql: `INSERT INTO gateway_projection_cursors (consumer_id, daemon_epoch, last_seq, updated_at)
          VALUES (?, ?, ?, ?)
          ON CONFLICT(consumer_id) DO UPDATE SET
            daemon_epoch = excluded.daemon_epoch,
            last_seq = CASE
              WHEN gateway_projection_cursors.daemon_epoch = excluded.daemon_epoch
                AND gateway_projection_cursors.last_seq > excluded.last_seq
              THEN gateway_projection_cursors.last_seq
              ELSE excluded.last_seq
            END,
            updated_at = excluded.updated_at`,
    args: [source, event.daemonEpoch, event.seq, now],
  });
  return stmts;
}

export async function advanceDurableProjectionCursor(
  db: Client,
  source: string,
  event: Pick<GatewayProjectionRecord, "daemonEpoch" | "seq" | "eventId" | "occurredAt">,
  now = Date.now(),
): Promise<void> {
  const previous = await readDurableProjectionCursor(db, source);
  const stmts = buildDurableCursorWriteStatements(source, previous, event, now);
  await db.batch(stmts, "write");
  advanceInMemoryProjectionCursor(db, source, event, now);
}

export function advanceInMemoryProjectionCursor(
  db: Client,
  source: string,
  event: Pick<GatewayProjectionRecord, "daemonEpoch" | "seq" | "eventId" | "occurredAt">,
  now = Date.now(),
): void {
  const state = stateForClient(db);
  const previous = state.cursors.get(source);
  if (previous && previous.daemonEpoch !== event.daemonEpoch) {
    let retired = state.retiredEpochs.get(source);
    if (!retired) {
      retired = new Set();
      state.retiredEpochs.set(source, retired);
    }
    retired.add(previous.daemonEpoch);
  }
  state.cursors.set(source, {
    source,
    daemonEpoch: event.daemonEpoch,
    throughSeq: event.seq,
    lastEventId: event.eventId,
    updatedAt: now,
  });
}

export function recordInMemoryProjectionGap(
  db: Client,
  gap: {
    daemonEpoch: string;
    afterSeq?: number | null;
    throughSeq?: number | null;
    reason: string;
    recordedAt?: number;
  },
): void {
  const state = stateForClient(db);
  state.gaps.push({
    daemonEpoch: gap.daemonEpoch,
    afterSeq: gap.afterSeq ?? null,
    throughSeq: gap.throughSeq ?? null,
    reason: gap.reason,
    recordedAt: gap.recordedAt ?? Date.now(),
  });
  if (state.gaps.length > MAX_RECORDED_GAPS) {
    state.gaps.splice(0, state.gaps.length - MAX_RECORDED_GAPS);
  }
}

export function getInMemoryProjectionGaps(db: Client): readonly InMemoryProjectionGapRecord[] {
  return [...stateForClient(db).gaps];
}

export function recordInMemoryProjectionQuarantine(
  db: Client,
  entry: InMemoryProjectionQuarantineRecord,
): void {
  const state = stateForClient(db);
  recordBoundedMap(state.quarantine, entry.eventId, entry, MAX_RECORDED_QUARANTINE);
}

export function getInMemoryProjectionQuarantine(
  db: Client,
): readonly InMemoryProjectionQuarantineRecord[] {
  return [...stateForClient(db).quarantine.values()];
}

/** Clear volatile in-memory projection cursor/dedup state (used in restart tests). */
export function resetInMemoryProjectionState(db: Client): void {
  clientStates.delete(unwrapClient(db));
}

/**
 * Apply one canonical daemon fact on the cutover Gateway architecture.
 *
 * Authoritative core/identities state lives in `nexus.db` and is read via declared
 * `core_shared_*_v1` and `identities_*_v1` views plus live RAM `nowStore` deltas.
 * Gateway writes ONLY its own declared `gateway_*` tables (`gateway_notifications`,
 * peer delivery failure ledgers, and transport outbox obligations).
 */
export async function applyCanonicalProjection(
  db: Client,
  event: CanonicalProjectionEvent,
  options?: ApplyCanonicalProjectionOptions,
): Promise<"applied" | "duplicate"> {
  if (event.version !== 1) {
    throw new ProjectionPayloadError(`unsupported projection version ${event.version}`);
  }
  // Fail-closed payload validation before touching cursor or Gateway-owned tables.
  validateCanonicalProjectionEvent(event);

  const state = stateForClient(db);
  const source = "daemon";
  const now = Date.now();

  if (await isRetiredDurableProjectionEpoch(db, source, event.daemonEpoch)) {
    const retiredContext = { epochChanged: false, replayedFromPriorEpoch: true, retiredEpoch: true };
    options?.onContext?.(retiredContext);
    return "duplicate";
  }

  const previous = await readDurableProjectionCursor(db, source);
  const epochChanged = previous !== undefined && previous.daemonEpoch !== event.daemonEpoch;

  if (!epochChanged && previous && event.seq <= previous.throughSeq) {
    const dupContext = { epochChanged: false, replayedFromPriorEpoch: false, retiredEpoch: false };
    options?.onContext?.(dupContext);
    options?.onBeforeCommit?.({ ...dupContext, outcome: "duplicate" });
    return "duplicate";
  }

  const priorEventEpoch = state.appliedEventEpochs.get(event.eventId);
  if (priorEventEpoch !== undefined) {
    const replayedFromPriorEpoch = priorEventEpoch !== event.daemonEpoch;
    const context = { epochChanged, replayedFromPriorEpoch, retiredEpoch: false };
    options?.onContext?.(context);
    options?.onBeforeCommit?.({ ...context, outcome: "duplicate" });
    await db.batch(buildDurableCursorWriteStatements(source, previous, event, now), "write");
    advanceInMemoryProjectionCursor(db, source, event, now);
    return "duplicate";
  }

  const alreadyAppliedStable = options?.isAlreadyAppliedStableEvent
    ? await options.isAlreadyAppliedStableEvent(db as unknown as Transaction)
    : await isAlreadyAppliedStableCanonicalEvent(db, event);

  if (alreadyAppliedStable) {
    const context = {
      epochChanged,
      replayedFromPriorEpoch: true,
      retiredEpoch: false,
      alreadyAppliedStable: true,
    };
    options?.onContext?.(context);
    options?.onBeforeCommit?.({ ...context, outcome: "duplicate" });
    await db.batch(buildDurableCursorWriteStatements(source, previous, event, now), "write");
    recordBoundedMap(state.appliedEventEpochs, event.eventId, event.daemonEpoch, MAX_APPLIED_EVENT_IDS);
    advanceInMemoryProjectionCursor(db, source, event, now);
    return "duplicate";
  }

  let wakeDeliveryFailures = false;
  const onDeliveryFailureRecorded = () => {
    wakeDeliveryFailures = true;
  };

  // Run idempotent Gateway-owned side effects first (compatible with PluginDbClientAdapter,
  // zero db.transaction('write'), zero swallowed missing required gateway_* tables).
  // In-memory applied witnesses and durable cursor are committed ONLY after side effects succeed.
  const pendingEffects = await prepareAndExecuteGatewaySideEffects(
    db,
    state,
    event,
    onDeliveryFailureRecorded,
  );
  const writeStmts: InStatement[] = [
    ...pendingEffects.batchStatements,
    ...buildDurableCursorWriteStatements(source, previous, event, now),
  ];
  const durableTopic = durableTopicForKind(event.kind);
  if (durableTopic) {
    const payloadJson = JSON.stringify(event.payload ?? {});
    writeStmts.push({
      sql: `INSERT INTO gateway_durable_events (
              event_id, daemon_epoch, daemon_seq, topic, kind,
              occurred_at, payload_json, payload_bytes
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(event_id) DO NOTHING`,
      args: [
        event.eventId,
        event.daemonEpoch,
        event.seq,
        durableTopic,
        event.kind,
        event.occurredAt,
        payloadJson,
        Buffer.byteLength(payloadJson, "utf8"),
      ],
    });
  }
  if (options?.recordAfterCommitObligation && event.kind === "message.accepted") {
    const payload = objectPayload(event.payload);
    const messageId = optionalString(payload.messageId) ?? null;
    const createdAt = optionalNumber(payload.createdAt) ?? event.occurredAt;
    writeStmts.push({
      sql: `INSERT INTO gateway_after_commit_obligations (
              event_id, daemon_epoch, seq, kind, message_id, event_json,
              state, attempts, last_error, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, 'pending', 0, NULL, ?, ?)
            ON CONFLICT(event_id) DO NOTHING`,
      args: [
        event.eventId,
        event.daemonEpoch,
        event.seq,
        event.kind,
        messageId,
        JSON.stringify(event),
        createdAt,
        createdAt,
      ],
    });
  }

  // Write metadata-only developer events into disposable stream.db BEFORE committing
  // the durable projection cursor (appendDeveloperEvent is idempotent per (topic, messageId)),
  // so crash/retry before cursor commit retries cleanly and crash after cursor commit never
  // loses developer events.
  if (event.kind === "message.accepted") {
    const streamDb = options?.streamDb ?? getBoundGatewayStreamDb(unwrapClient(db));
    if (streamDb && isPlainObject(event.payload)) {
      recordDeveloperMessageEvents(streamDb, event.payload, event.occurredAt);
    }
  }

  const context = { epochChanged, replayedFromPriorEpoch: false, retiredEpoch: false };
  options?.onContext?.(context);
  options?.onBeforeNewCommit?.();
  options?.onBeforeCommit?.({ ...context, outcome: "applied" });
  await db.batch(writeStmts, "write");

  // Mutate in-memory applied witnesses STRICTLY AFTER durable commit succeeds so transient
  // storage failures (e.g. SQLITE_BUSY) never skip obligations on retry.
  pendingEffects.onCommitted();
  recordBoundedMap(state.appliedEventEpochs, event.eventId, event.daemonEpoch, MAX_APPLIED_EVENT_IDS);
  advanceInMemoryProjectionCursor(db, source, event, now);

  if (event.kind === "message.accepted") {
    notifyTransportOutbox();
  }
  if (event.kind === "delivery.settled" || wakeDeliveryFailures) {
    wakePeerDeliveryFailures();
  }
  return "applied";
}

/**
 * Fast path for a contiguous burst of fresh identity/runtime descriptors.
 * Validates every payload fail-closed and advances the durable cursor atomically via `db.batch`.
 */
export async function commitDescriptorBurst(
  db: Client,
  events: CanonicalProjectionEvent[],
  beforeCommit: () => void,
  _options?: { skipClassAProjectionEventLog?: boolean },
): Promise<boolean> {
  if (events.length === 0) return false;
  // Metadata updates may carry ACL-relevant role changes that require atomic role audit writes.
  if (events.some((event) => event.kind === "identity.metadata.updated")) return false;
  const state = stateForClient(db);
  const first = events[0]!;
  const cursor = await readDurableProjectionCursor(db, "daemon");
  if ((cursor && cursor.daemonEpoch !== first.daemonEpoch) || first.seq !== (cursor?.throughSeq ?? 0) + 1) {
    return false;
  }
  for (const event of events) {
    if (event.version !== 1) throw new ProjectionPayloadError(`unsupported projection version ${event.version}`);
    validateCanonicalProjectionEvent(event);
  }
  beforeCommit();
  const now = Date.now();
  const tail = events.at(-1)!;
  await db.batch(buildDurableCursorWriteStatements("daemon", cursor, tail, now), "write");
  for (const event of events) {
    recordBoundedMap(state.appliedEventEpochs, event.eventId, event.daemonEpoch, MAX_APPLIED_EVENT_IDS);
  }
  advanceInMemoryProjectionCursor(db, "daemon", tail, now);
  return true;
}

function validateCanonicalProjectionEvent(event: CanonicalProjectionEvent): void {
  const payload = objectPayload(event.payload);
  switch (event.kind) {
    case "identity.upserted":
    case "identity.removed":
    case "identity.lifecycle":
      requiredString(payload, "agentId");
      return;
    case "identity.metadata.updated":
      requiredString(payload, "agentId");
      requiredNonNegativeInteger(payload, "revision");
      return;
    case "grant.audit":
      return;
    case "runtime.upserted":
      requiredString(payload, "runtimeId");
      requiredString(payload, "agentId");
      try {
        if (payload.modelReport != null) parseRuntimeModelReport(payload.modelReport);
        if (payload.supervisionReport != null) parseRuntimeSupervisionReport(payload.supervisionReport);
      } catch (err) {
        throw new ProjectionPayloadError(err instanceof Error ? err.message : String(err), { cause: err });
      }
      return;
    case "runtime.supervision.changed":
      try {
        parseRuntimeSupervisionChange(payload);
      } catch (err) {
        throw new ProjectionPayloadError(err instanceof Error ? err.message : String(err), { cause: err });
      }
      return;
    case "runtime.stopped":
    case "presence.changed":
      requiredString(payload, "runtimeId");
      return;
    case "runtime.subagents.changed":
      requiredString(payload, "runtimeId");
      requiredString(payload, "agentId");
      return;
    case "thread.declared":
      requiredString(payload, "threadId");
      if (payload.deleted !== true) requiredString(payload, "name");
      return;
    case "thread.membership.changed":
      requiredString(payload, "threadId");
      if (Array.isArray(payload.members)) {
        for (const raw of payload.members) {
          const member = typeof raw === "string" ? { name: raw } : objectPayload(raw);
          if (!optionalString(member.agentId)) requiredString(member, "name");
        }
      }
      return;
    case "topic.declared":
      requiredString(payload, "topic");
      return;
    case "topic.subscription.changed":
      requiredString(payload, "topic");
      if (Array.isArray(payload.subscribers)) {
        for (const raw of payload.subscribers) objectPayload(raw);
      }
      return;
    case "message.accepted":
      requiredString(payload, "messageId");
      requiredString(payload, "scope");
      requiredString(payload, "body");
      if (payload.provenance !== undefined) objectPayload(payload.provenance);
      return;
    case "delivery.settled": {
      requiredString(payload, "messageId");
      requiredString(payload, "state");
      const recipientSessionId = optionalString(payload.recipientSessionId);
      const recipientAgentId = optionalString(payload.recipientAgentId)
        ?? (recipientSessionId ? `session:${recipientSessionId}` : undefined);
      if (!recipientAgentId) throw new ProjectionPayloadError("delivery settlement requires recipient identity");
      return;
    }
    case "notification.emitted":
      requiredString(payload, "messageId");
      requiredString(payload, "body");
      if (payload.provenance !== undefined) objectPayload(payload.provenance);
      return;
    default:
      throw new ProjectionPayloadError(`unsupported projection kind ${String(event.kind)}`);
  }
}

async function prepareAndExecuteGatewaySideEffects(
  db: Client,
  state: ProjectionClientState,
  event: CanonicalProjectionEvent,
  onPeerFailureEnqueued?: () => void,
): Promise<{ batchStatements: InStatement[]; onCommitted: () => void }> {
  const payload = objectPayload(event.payload);
  switch (event.kind) {
    case "identity.metadata.updated": {
      const agentId = requiredString(payload, "agentId");
      const metadata = isPlainObject(payload.metadata) ? payload.metadata : {};
      const revision = requiredNonNegativeInteger(payload, "revision");
      const roleAudit = await agentRoleChangeAuditStatement(
        db,
        agentId,
        metadata,
        revision,
        event.occurredAt,
      );
      return {
        batchStatements: roleAudit ? [roleAudit] : [],
        onCommitted: () => {},
      };
    }
    case "message.accepted": {
      const messageId = requiredString(payload, "messageId");
      const scope = requiredString(payload, "scope");
      const createdAt = optionalNumber(payload.createdAt) ?? event.occurredAt;
      if (!state.appliedMessageIds.has(messageId)) {
        // Mirror peer-tagged DMs into Gateway-owned `gateway_peer_messages` so
        // post-commit peer delivery failure reporting & out-of-order reconciliation
        // have durable access to `metadata.peer` (Core's `core_shared_thread_messages_v1`
        // stores threads only).
        const metadata = payload.metadata && typeof payload.metadata === "object" && !Array.isArray(payload.metadata)
          ? (payload.metadata as Record<string, unknown>)
          : undefined;
        const hasPeerMetadata = Boolean(
          metadata?.peer && typeof metadata.peer === "object" && !Array.isArray(metadata.peer),
        );
        if (scope === "dm" && hasPeerMetadata) {
          await db.execute({
            sql: `INSERT INTO gateway_peer_messages (
                    message_id, kind, from_name, from_agent_id, to_name, to_agent_id,
                    thread_id, topic, summary, body, provenance_json, metadata_json, created_at
                  ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                  ON CONFLICT(message_id) DO NOTHING`,
            args: [
              messageId,
              scope,
              optionalString(payload.fromName) ?? null,
              optionalString(payload.fromAgentId) ?? null,
              optionalString(payload.toName) ?? null,
              optionalString(payload.toAgentId) ?? null,
              optionalString(payload.threadId) ?? null,
              optionalString(payload.topic) ?? null,
              optionalString(payload.summary) ?? null,
              requiredString(payload, "body"),
              JSON.stringify(payload.provenance ?? {}),
              JSON.stringify(metadata ?? {}),
              createdAt,
            ],
          });
        }
        const prefix = `${messageId}\0`;
        const inMemoryErrors: Array<{ recipientAgentId: string; attempt: number; settledAt: number }> = [];
        for (const [key, witness] of state.appliedDelivery.entries()) {
          if (!key.startsWith(prefix)) continue;
          if (witness.state !== "error" || witness.attempt === undefined) continue;
          inMemoryErrors.push({
            recipientAgentId: key.slice(prefix.length),
            attempt: witness.attempt,
            settledAt: witness.settledAt,
          });
        }
        const reconciled = await reconcilePendingDeliveryFailureForMessage(
          db as unknown as Transaction,
          messageId,
          createdAt,
          inMemoryErrors,
        );
        if (reconciled) onPeerFailureEnqueued?.();
        await enqueueObligationsForMessage(db, {
          messageId,
          kind: scope,
          toName: optionalString(payload.toName) ?? undefined,
          threadId: optionalString(payload.threadId) ?? undefined,
          body: requiredString(payload, "body"),
          createdAt,
        });
      }
      return {
        batchStatements: [],
        onCommitted: () => {
          recordBoundedSet(state.appliedMessageIds, messageId, MAX_APPLIED_MESSAGE_IDS);
        },
      };
    }
    case "delivery.settled": {
      const messageId = requiredString(payload, "messageId");
      const recipientSessionId = optionalString(payload.recipientSessionId);
      const recipientAgentId = optionalString(payload.recipientAgentId)
        ?? (recipientSessionId ? `session:${recipientSessionId}` : "unknown");
      const settledAt = deliverySettledAt(payload, event.occurredAt);
      const deliveryKey = `${messageId}\0${recipientAgentId}`;
      const attempt = optionalNumber(payload.attempt);
      const witness: AppliedDeliveryWitness = {
        state: requiredString(payload, "state"),
        ...(attempt !== null ? { attempt } : {}),
        settledAt,
        errorJson: deliveryErrorJson(payload),
        lastEventId: event.eventId,
      };
      const enqueued = await enqueuePeerDeliveryFailure(db as unknown as Transaction, payload, event.occurredAt);
      if (enqueued) onPeerFailureEnqueued?.();
      return {
        batchStatements: [],
        onCommitted: () => {
          recordBoundedMap(state.appliedDelivery, deliveryKey, witness, MAX_APPLIED_DELIVERY_KEYS);
        },
      };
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
      return {
        batchStatements: [
          {
            sql: `INSERT INTO gateway_notifications
                  (notification_id, message_id, source, target_json, summary, body, created_at)
                  VALUES (?, ?, ?, ?, ?, ?, ?)
                  ON CONFLICT(notification_id) DO NOTHING`,
            args: [
              messageId,
              messageId,
              optionalString(provenance.from) ?? optionalString(payload.fromName),
              JSON.stringify(target),
              optionalString(payload.summary),
              requiredString(payload, "body"),
              optionalNumber(payload.createdAt) ?? event.occurredAt,
            ],
          },
        ],
        onCommitted: () => {},
      };
    }
    default:
      // All other canonical domains (identities, runtimes, threads, topics, ACL audit)
      // are written authoritatively by core/identities in nexus.db and reflected live
      // into RAM `nowStore` by `GatewayProjectionService`.
      return {
        batchStatements: [],
        onCommitted: () => {},
      };
  }
}

async function isAlreadyAppliedStableCanonicalEvent(
  db: Client,
  event: CanonicalProjectionEvent,
): Promise<boolean> {
  if (!isPlainObject(event.payload)) return false;
  const payload = event.payload;
  const state = stateForClient(db);

  if (event.kind === "notification.emitted") {
    const messageId = optionalString(payload.messageId);
    if (!messageId) return false;
    const existing = await db.execute({
      sql: "SELECT 1 FROM gateway_notifications WHERE notification_id = ? LIMIT 1",
      args: [messageId],
    });
    return existing.rows.length > 0;
  }

  if (event.kind === "message.accepted") {
    const messageId = optionalString(payload.messageId);
    if (!messageId) return false;
    return state.appliedMessageIds.has(messageId);
  }

  if (event.kind === "delivery.settled") {
    const messageId = optionalString(payload.messageId);
    const recipientSessionId = optionalString(payload.recipientSessionId);
    const recipientAgentId = optionalString(payload.recipientAgentId)
      ?? (recipientSessionId ? `session:${recipientSessionId}` : null);
    const incomingState = optionalString(payload.state);
    if (!messageId || !recipientAgentId || !incomingState) return false;
    const witness = state.appliedDelivery.get(`${messageId}\0${recipientAgentId}`);
    if (!witness) return false;
    if (witness.lastEventId === event.eventId) return true;
    const eventSettledAt = deliverySettledAt(payload, event.occurredAt);
    if (witness.settledAt > eventSettledAt) return true;
    if (witness.settledAt < eventSettledAt) return false;
    const existingIdentity = parseDeliveryAttemptIdentity(witness.lastEventId);
    const incomingIdentity = parseDeliveryAttemptIdentity(event.eventId);
    if (
      existingIdentity
      && incomingIdentity
      && existingIdentity.inFlightId === incomingIdentity.inFlightId
    ) {
      if (incomingIdentity.attemptCount < existingIdentity.attemptCount) return true;
      if (incomingIdentity.attemptCount > existingIdentity.attemptCount) return false;
      const existingPhase = deliveryStatePhaseRank(witness.state);
      const incomingPhase = deliveryStatePhaseRank(incomingState);
      if (existingPhase !== null && incomingPhase !== null) {
        if (incomingPhase > existingPhase) return false;
        if (incomingPhase < existingPhase) return true;
      }
    }
    return witness.state === incomingState && witness.errorJson === deliveryErrorJson(payload);
  }

  return false;
}

function objectPayload(value: unknown): Record<string, unknown> {
  if (!value || typeof value !== "object" || Array.isArray(value)) {
    throw new ProjectionPayloadError("projection payload must be an object");
  }
  return value as Record<string, unknown>;
}

function requiredString(payload: Record<string, unknown>, key: string): string {
  const value = payload[key];
  if (typeof value !== "string" || value.length === 0) {
    throw new ProjectionPayloadError(`projection payload requires ${key}`);
  }
  return value;
}

function optionalString(value: unknown): string | null {
  return typeof value === "string" && value.length > 0 ? value : null;
}

function optionalNumber(value: unknown): number | null {
  return typeof value === "number" && Number.isFinite(value) ? value : null;
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function optionalNonNegativeInteger(value: unknown): number | null {
  return typeof value === "number" && Number.isInteger(value) && value >= 0 ? value : null;
}

function requiredNonNegativeInteger(payload: Record<string, unknown>, key: string): number {
  const parsed = optionalNonNegativeInteger(payload[key]);
  if (parsed === null) {
    throw new ProjectionPayloadError(`projection payload requires non-negative integer ${key}`);
  }
  return parsed;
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
