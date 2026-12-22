import type { Client } from "@libsql/client";

import {
  DEFAULT_AFTER_COMMIT_OBLIGATION_PAGE_SIZE,
  getAfterCommitObligation,
  listAfterCommitObligationEventIds,
  listAfterCommitObligations,
  recordAfterCommitObligationFailure,
  settleAfterCommitObligation,
  summarizeAfterCommitObligations,
  type AfterCommitObligationCursor,
  type AfterCommitObligationRecord,
  type AfterCommitObligationState,
} from "../store/repos/afterCommitObligations";
import {
  formatErrorForLog,
  isTransientStorageError,
  sanitizeStatusErrorClass,
  type SafeStatusErrorClass,
} from "../store/storageErrors";
import {
  advanceDurableProjectionCursor,
  applyCanonicalProjection,
  commitDescriptorBurst,
  isRetiredDurableProjectionEpoch,
  ProjectionPayloadError,
  readDurableProjectionCursor,
  recordInMemoryProjectionGap,
  recordInMemoryProjectionQuarantine,
  type CanonicalProjectionEvent,
} from "./apply";
import { notifyTransportOutbox } from "../transport/outbox";

export { isTransientStorageError };

export type ProjectionFrame =
  | { t: "projection"; event: CanonicalProjectionEvent }
  | {
      t: "durable.event" | "raw.durable";
      event?: CanonicalProjectionEvent;
      eventId?: string;
      daemonEpoch?: string;
      seq?: number;
      occurredAt?: number;
      kind?: CanonicalProjectionEvent["kind"];
      version?: number;
      payload?: unknown;
    }
  | {
      t: "projection.gap";
      gap: {
        daemonEpoch: string;
        afterSeq?: number;
        throughSeq?: number;
        reason: string;
        recordedAt?: number;
      };
    };

export interface ProjectionTransport {
  ack(ack: { daemonEpoch: string; throughSeq: number }): Promise<unknown>;
}

export interface ProjectionSkippedFailure {
  stage: "afterCommit" | "transport.ack" | "pump.handleFrame";
  eventId: string;
  daemonEpoch: string;
  seq: number;
  attempts: number;
  errorClass: string;
  diagnostic: string;
  skippedAt: number;
}

export interface GatewayProjectionConsumerDiagnostics {
  skippedAfterCommit: number;
  skippedAck: number;
  pendingAfterCommit: number;
  lastSkipped: ProjectionSkippedFailure | null;
}

export interface ProjectionAfterCommitContext {
  epochChanged: boolean;
  /** Whether a durable `gateway_after_commit_obligations` row was recorded for this event. */
  afterCommitObligationRecorded?: boolean;
}

export interface GatewayProjectionConsumerOptions {
  afterCommit?: (
    event: CanonicalProjectionEvent,
    result: "applied" | "duplicate",
    context: ProjectionAfterCommitContext,
  ) => Promise<void>;
  /**
   * Optional predicate controlling whether a `message.accepted` event records a durable
   * `gateway_after_commit_obligations` row (defaults to `true`). Evaluated once per event
   * before `applyCanonicalProjection` commits.
   */
  shouldRecordAfterCommitObligation?: (event: CanonicalProjectionEvent) => boolean;
  now?: () => number;
  /**
   * Deprecated: transient afterCommit storage failures are never dropped or ACKed away;
   * they retain an owned retry obligation until durably admitted.
   */
  maxPostCommitRetries?: number;
  /** Maximum retries after a transient transport.ack failure before logging, recording, and settling. Default: 3. */
  maxAckRetries?: number;
  /** Optional observer invoked when a non-transient afterCommit or ACK failure is recorded. */
  onSkippedFailure?: (failure: ProjectionSkippedFailure) => void;
  /** Skip writing Class A status churn into `projection_events` (default false unless enabled by GatewayProjectionService). */
  skipClassAProjectionEventLog?: boolean;
  /** Skip writing Class B durable facts into legacy `projection_events` (e.g. when `rawEventQueue` is active). */
  skipLegacyProjectionEventLog?: boolean | (() => boolean);
}

export interface ProjectionFrameOutcome {
  outcome: "applied" | "duplicate" | "quarantined" | "gap";
  /** The consumer saw a frame past its cursor: frames the daemon still holds are missing. */
  sequenceGap?: boolean;
  /** A daemon-declared loss boundary was accepted: state carried by the lost events needs backfill. */
  lossAccepted?: boolean;
  daemonEpoch?: string;
  throughSeq?: number;
  afterCommitSkipped?: boolean;
  afterCommitErrorClass?: SafeStatusErrorClass;
  ackSkipped?: boolean;
  ackErrorClass?: SafeStatusErrorClass;
}

export interface DurableObligationSummary {
  pendingCount: number;
  failedCount: number;
  lastFailedErrorClass: SafeStatusErrorClass | null;
  lastFailedAt: number | null;
}

/** Sanitized allowlisted short error class token for public status surfaces. */
export function formatProjectionError(error: unknown): string {
  return sanitizeStatusErrorClass(error, "projection_error");
}

const MAX_PENDING_AFTER_COMMIT = 1024;
const DEFAULT_MAX_ACK_RETRIES = 3;

const NON_TRANSIENT_ACK_ERROR_NAMES = new Set([
  "TypeError",
  "RangeError",
  "SyntaxError",
  "ReferenceError",
  "URIError",
  "EvalError",
  "ValidationError",
  "GatewayError",
]);

const TRANSIENT_ACK_CODES = new Set([
  "EIO",
  "EPIPE",
  "ECONNRESET",
  "ECONNREFUSED",
  "ECONNABORTED",
  "ETIMEDOUT",
  "EAGAIN",
  "EWOULDBLOCK",
  "ESHUTDOWN",
  "ENOTCONN",
  "EHOSTUNREACH",
  "ENETUNREACH",
  "ERR_SOCKET_CLOSED",
  "ERR_STREAM_DESTROYED",
  "ERR_STREAM_WRITE_AFTER_END",
]);

function isTransientAckError(error: unknown): boolean {
  if (isTransientStorageError(error)) return true;
  const seen = new Set<unknown>();
  let current: unknown = error;
  for (let depth = 0; depth < 4 && current !== undefined && current !== null; depth += 1) {
    if (seen.has(current)) break;
    seen.add(current);
    if (typeof current !== "object") break;
    const record = current as {
      name?: unknown;
      code?: unknown;
      rawCode?: unknown;
      cause?: unknown;
    };
    if (typeof record.name === "string" && NON_TRANSIENT_ACK_ERROR_NAMES.has(record.name)) {
      return false;
    }
    for (const candidate of [record.code, record.rawCode]) {
      if (typeof candidate !== "string" || candidate.length === 0) continue;
      const upper = candidate.trim().toUpperCase();
      if (TRANSIENT_ACK_CODES.has(upper)) return true;
      if (
        upper.startsWith("ERR_INVALID_")
        || upper.startsWith("SQLITE_CONSTRAINT")
        || upper.startsWith("INVALID_")
      ) {
        return false;
      }
    }
    current = record.cause;
  }
  return error instanceof Error;
}

function setBoundedMapEntry<K, V>(map: Map<K, V>, key: K, value: V, maxSize: number): void {
  if (!map.has(key) && map.size >= maxSize) {
    const oldest = map.keys().next().value;
    if (oldest !== undefined) map.delete(oldest);
  }
  map.set(key, value);
}

/** Ordered, single-consumer daemon projection application and ACK boundary. */
export class GatewayProjectionConsumer {
  private readonly now: () => number;
  private readonly maxAckRetries: number;
  private readonly pendingAfterCommit = new Map<string, "durable" | "memory">();
  private readonly pendingEpochChanges = new Set<string>();
  private readonly ackFailures = new Map<string, number>();
  private skippedAfterCommit = 0;
  private skippedAck = 0;
  private lastSkipped: ProjectionSkippedFailure | null = null;

  constructor(
    private readonly db: Client,
    private readonly transport: ProjectionTransport,
    private readonly options: GatewayProjectionConsumerOptions = {},
  ) {
    this.now = options.now ?? Date.now;
    this.maxAckRetries = Math.max(
      0,
      Math.floor(options.maxAckRetries ?? DEFAULT_MAX_ACK_RETRIES),
    );
  }

  diagnostics(): GatewayProjectionConsumerDiagnostics {
    return {
      skippedAfterCommit: this.skippedAfterCommit,
      skippedAck: this.skippedAck,
      pendingAfterCommit: this.pendingAfterCommit.size,
      lastSkipped: this.lastSkipped ? { ...this.lastSkipped } : null,
    };
  }

  /**
   * Synchronize in-memory pending counts with durable SQLite post-commit obligations
   * so service replacement and recovery immediately reflect true durable ownership.
   */
  async syncDurableObligations(): Promise<DurableObligationSummary> {
    const summary = await summarizeAfterCommitObligations(this.db);
    for (const [eventId, source] of this.pendingAfterCommit) {
      if (source === "durable") {
        this.pendingAfterCommit.delete(eventId);
      }
    }
    if (summary.pendingCount > 0) {
      const pendingEventIds = await listAfterCommitObligationEventIds(this.db, {
        states: ["pending"],
        limit: MAX_PENDING_AFTER_COMMIT,
      });
      for (const eventId of pendingEventIds) {
        this.markPendingAfterCommit(eventId, "durable");
      }
    }
    return {
      pendingCount: summary.pendingCount,
      failedCount: summary.failedCount,
      lastFailedErrorClass: summary.failedCount > 0
        ? ((summary.lastFailedErrorClass as SafeStatusErrorClass | null) ?? "projection_error")
        : null,
      lastFailedAt: summary.failedCount > 0 ? summary.lastFailedAt : null,
    };
  }

  /**
   * Drain durable post-commit obligations directly from SQLite so recovery survives clean
   * service replacement even when the durable canonical cursor has already advanced and
   * the daemon does not replay the committed event.
   */
  async drainDurableObligations(
    options: { includeFailed?: boolean; shouldStop?: () => boolean } = {},
  ): Promise<DurableObligationSummary> {
    const states: readonly AfterCommitObligationState[] = options.includeFailed
      ? ["pending", "failed"]
      : ["pending"];
    const pageSize = DEFAULT_AFTER_COMMIT_OBLIGATION_PAGE_SIZE;
    let cursor: AfterCommitObligationCursor | undefined;

    for (;;) {
      if (options.shouldStop?.()) break;
      const page = await listAfterCommitObligations(this.db, {
        states,
        limit: pageSize,
        after: cursor,
      });
      if (page.length === 0) break;

      for (const obligation of page) {
        if (obligation.state === "pending") {
          this.markPendingAfterCommit(obligation.eventId, "durable");
        }
      }
      for (const obligation of page) {
        if (options.shouldStop?.()) break;
        await this.executeDurableObligation(obligation);
      }

      // Never stop early on `page.length < pageSize`: daemon `plugin_db.rs` may truncate a
      // response at its 1 MiB payload ceiling even when more rows remain after `last`.
      // Advance keyset cursor until an empty page is returned (with progress guard).
      const last = page[page.length - 1]!;
      const nextCursor: AfterCommitObligationCursor = {
        createdAt: last.createdAt,
        seq: last.seq,
        eventId: last.eventId,
      };
      if (
        cursor
        && cursor.createdAt === nextCursor.createdAt
        && cursor.seq === nextCursor.seq
        && cursor.eventId === nextCursor.eventId
      ) {
        break;
      }
      cursor = nextCursor;
    }

    return this.syncDurableObligations();
  }

  private async executeDurableObligation(obligation: AfterCommitObligationRecord): Promise<void> {
    const event = obligation.event;
    const epochChanged = this.pendingEpochChanges.has(obligation.eventId);
    if (event.kind === "message.accepted") {
      notifyTransportOutbox();
    }
    let callbackError: unknown;
    let callbackFailed = false;
    try {
      await this.options.afterCommit?.(event, "applied", { epochChanged });
    } catch (error) {
      callbackError = error;
      callbackFailed = true;
    }

    if (!callbackFailed) {
      // Separate settlement DELETE persistence from callback execution: any storage error
      // deleting the obligation MUST retain durable pending ownership and rethrow for backoff,
      // never be misclassified as a skipped callback failure.
      try {
        await settleAfterCommitObligation(this.db, obligation.eventId);
      } catch (storageError) {
        this.markPendingAfterCommit(obligation.eventId, "durable");
        throw storageError;
      }
      this.pendingAfterCommit.delete(obligation.eventId);
      this.pendingEpochChanges.delete(obligation.eventId);
      return;
    }

    if (isTransientStorageError(callbackError)) {
      const errorClass = sanitizeStatusErrorClass(callbackError, "projection_error");
      await this.bestEffortRecordTransientFailure(obligation.eventId, errorClass);
      this.markPendingAfterCommit(obligation.eventId, "durable");
      throw callbackError;
    }
    const errorClass = this.recordSkippedFailure(
      "afterCommit",
      event,
      obligation.attempts + 1,
      callbackError,
    );
    // Durable state='failed' persistence MUST succeed before releasing pending ownership;
    // if the UPDATE itself fails, retain pending ownership and rethrow for backoff.
    try {
      await recordAfterCommitObligationFailure(
        this.db,
        obligation.eventId,
        "failed",
        errorClass,
        this.now(),
      );
    } catch (persistError) {
      this.markPendingAfterCommit(obligation.eventId, "durable");
      throw persistError;
    }
    this.pendingAfterCommit.delete(obligation.eventId);
    this.pendingEpochChanges.delete(obligation.eventId);
  }

  private readonly precommitted = new WeakSet<CanonicalProjectionEvent>();

  async prepareDescriptorBurst(queue: readonly ProjectionFrame[]): Promise<void> {
    const events: CanonicalProjectionEvent[] = [];
    for (const frame of queue) {
      if (frame.t !== "projection") break;
      const event = frame.event;
      if (!isProjectionEvent(event) || event.version !== 1 || this.precommitted.has(event)
        || (event.kind !== "identity.upserted" && event.kind !== "runtime.upserted")) break;
      const previous = events.at(-1);
      if (previous && (previous.daemonEpoch !== event.daemonEpoch || previous.seq + 1 !== event.seq)) break;
      events.push(event);
      if (events.length === 32) break;
    }
    if (events.length < 2) return;
    let attemptedCommit = false;
    try {
      if (
        await commitDescriptorBurst(this.db, events, () => { attemptedCommit = true; }, {
          skipClassAProjectionEventLog: this.options.skipClassAProjectionEventLog ?? false,
        })
      ) {
        for (const event of events) this.precommitted.add(event);
      }
    } catch (error) {
      // An ambiguous commit still owes subscribers their canonical reread before ACK.
      if (attemptedCommit) {
        for (const event of events) this.markPendingAfterCommit(event.eventId, "memory");
      }
      if (isTransientStorageError(error)) throw error;
      // A duplicate, collision or invalid payload rolls back the batch. The ordinary
      // frame handler classifies it at its original position in the stream.
    }
  }

  async handleFrame(frame: ProjectionFrame): Promise<ProjectionFrameOutcome> {
    if (frame.t === "projection.gap") {
      return this.handleDeclaredGap(frame.gap);
    }

    const optSkipLegacy = typeof this.options.skipLegacyProjectionEventLog === "function"
      ? this.options.skipLegacyProjectionEventLog()
      : (this.options.skipLegacyProjectionEventLog ?? false);
    const skipLegacyProjectionEventLog =
      frame.t === "durable.event" || frame.t === "raw.durable" || optSkipLegacy;
    const event = frame.t === "projection" ? frame.event : extractDurableEvent(frame);
    if (!isProjectionEvent(event)) {
      await this.quarantine(event, "malformed projection envelope");
      return { outcome: "quarantined" };
    }
    if (this.precommitted.delete(event)) {
      return this.settleEvent(event, "applied", { epochChanged: false });
    }
    const cursor = await readDurableProjectionCursor(this.db, "daemon");
    if (
      cursor
      && cursor.daemonEpoch !== event.daemonEpoch
      && await isRetiredDurableProjectionEpoch(this.db, "daemon", event.daemonEpoch)
    ) {
      return { outcome: "duplicate" };
    }
    const expected = cursor?.daemonEpoch === event.daemonEpoch
      ? cursor.throughSeq + 1
      : 1;
    if (event.seq > expected) {
      recordInMemoryProjectionGap(this.db, {
        daemonEpoch: event.daemonEpoch,
        afterSeq: expected - 1,
        throughSeq: event.seq - 1,
        reason: "sequence_gap",
        recordedAt: this.now(),
      });
      return { outcome: "gap", sequenceGap: true };
    }

    let result: "applied" | "duplicate";
    let attemptedNewCommit = false;
    let attemptedEpochCommit = false;
    let epochChanged = false;
    let retiredEpoch = false;
    const recordAfterCommitObligation =
      event.kind === "message.accepted" &&
      (this.options.shouldRecordAfterCommitObligation
        ? this.options.shouldRecordAfterCommitObligation(event)
        : true);
    try {
      result = await applyCanonicalProjection(this.db, event, {
        recordAfterCommitObligation,
        skipClassAProjectionEventLog: this.options.skipClassAProjectionEventLog ?? false,
        skipLegacyProjectionEventLog,
        onBeforeNewCommit: () => {
          attemptedNewCommit = true;
        },
        onBeforeCommit: (context) => {
          if (context.epochChanged) {
            attemptedEpochCommit = true;
          }
        },
        onContext: (context) => {
          epochChanged = context.epochChanged;
          retiredEpoch = context.retiredEpoch ?? false;
        },
      });
    } catch (error) {
      // ONLY genuine schema/payload validation failures (`ProjectionPayloadError`) may be
      // quarantined and ACKed past. Storage, plugin-db rate limits, IPC failures, missing
      // required tables, and any other infrastructure errors MUST retry without advancing
      // the durable cursor or ACKing the valid event.
      if (!(error instanceof ProjectionPayloadError)) {
        // If a new-insert batch failed at/after commit, SQLite may have committed the durable
        // obligation before surfacing a transient error; mark post-commit work pending so retry
        // still completes afterCommit + wakes before ACKing.
        if (attemptedNewCommit) {
          this.markPendingAfterCommit(
            event.eventId,
            event.kind === "message.accepted" ? "durable" : "memory",
          );
        }
        if (attemptedEpochCommit) {
          this.pendingEpochChanges.add(event.eventId);
        }
        throw error;
      }
      await this.quarantineAndSettle(
        event,
        error.message,
      );
      return {
        outcome: "quarantined",
        daemonEpoch: event.daemonEpoch,
        throughSeq: event.seq,
      };
    }

    if (retiredEpoch) {
      return { outcome: "duplicate" };
    }

    return this.settleEvent(event, result, {
      epochChanged,
      afterCommitObligationRecorded: recordAfterCommitObligation,
    });
  }

  private async settleEvent(
    event: CanonicalProjectionEvent,
    result: "applied" | "duplicate",
    context: ProjectionAfterCommitContext = { epochChanged: false },
  ): Promise<ProjectionFrameOutcome> {
    // Track unfinished post-commit work durably in SQLite (and in-memory for non-message events)
    // so retries AND clean service replacements complete afterCommit before settlement, while
    // preserving once-only duplicate suppression once settled (e.g. lost-ACK retries).
    const durableObligation =
      result === "duplicate" && event.kind === "message.accepted"
        ? await getAfterCommitObligation(this.db, event.eventId)
        : null;
    const retryingUnfinishedAfterCommit =
      result === "duplicate"
      && (durableObligation !== null || this.pendingAfterCommit.has(event.eventId));
    const hasDurableObligation =
      event.kind === "message.accepted" &&
      ((context.afterCommitObligationRecorded ?? true) || durableObligation !== null);
    if (result === "applied") {
      this.markPendingAfterCommit(
        event.eventId,
        hasDurableObligation ? "durable" : "memory",
      );
    } else if (durableObligation !== null) {
      this.markPendingAfterCommit(event.eventId, "durable");
    }
    if (retryingUnfinishedAfterCommit && event.kind === "message.accepted") {
      notifyTransportOutbox();
    }
    const effectiveResult: "applied" | "duplicate" =
      retryingUnfinishedAfterCommit ? "applied" : result;
    const effectiveEpochChanged =
      context.epochChanged || this.pendingEpochChanges.has(event.eventId);
    if (effectiveEpochChanged) {
      this.pendingEpochChanges.add(event.eventId);
    }
    let afterCommitSkipped = false;
    let afterCommitErrorClass: SafeStatusErrorClass | undefined;
    let callbackError: unknown;
    let callbackFailed = false;
    try {
      await this.options.afterCommit?.(event, effectiveResult, {
        epochChanged: effectiveEpochChanged,
        afterCommitObligationRecorded: hasDurableObligation,
      });
    } catch (error) {
      callbackError = error;
      callbackFailed = true;
    }

    if (!callbackFailed) {
      if (effectiveResult === "applied") {
        if (hasDurableObligation) {
          // Separate obligation settlement DELETE errors from callback failures: if settlement
          // storage fails, retain pending ownership and rethrow WITHOUT ACKing.
          try {
            await settleAfterCommitObligation(this.db, event.eventId);
          } catch (storageError) {
            this.markPendingAfterCommit(event.eventId, "durable");
            throw storageError;
          }
        }
        this.pendingAfterCommit.delete(event.eventId);
      }
      this.pendingEpochChanges.delete(event.eventId);
    } else if (isTransientStorageError(callbackError)) {
      // Transient storage error (e.g. SQLITE_BUSY / SQLITE_FULL):
      // NEVER delete the durable obligation, NEVER clear pendingAfterCommit, and NEVER ACK
      // away an unadmitted post-commit obligation. Rethrow so the caller retains the head
      // frame with bounded backoff and visible degraded status until admission succeeds.
      if (effectiveResult === "applied") {
        const errorClass = sanitizeStatusErrorClass(callbackError, "projection_error");
        if (hasDurableObligation) {
          await this.bestEffortRecordTransientFailure(event.eventId, errorClass);
        }
        this.markPendingAfterCommit(
          event.eventId,
          hasDurableObligation ? "durable" : "memory",
        );
      }
      throw callbackError;
    } else {
      // Genuine non-transient afterCommit error (e.g. programmatic/schema/constraint bug):
      // Canonical row is already committed so NEVER quarantine it. Retain the durable obligation
      // in SQLite with state='failed' (NEVER delete it!) so required work remains durably owned
      // across replacement and recoverable once the fault clears. If persisting state='failed'
      // itself fails, retain pending ownership and rethrow WITHOUT ACKing!
      afterCommitSkipped = true;
      afterCommitErrorClass = this.recordSkippedFailure("afterCommit", event, 1, callbackError);
      if (effectiveResult === "applied") {
        if (hasDurableObligation) {
          try {
            await recordAfterCommitObligationFailure(
              this.db,
              event.eventId,
              "failed",
              afterCommitErrorClass,
              this.now(),
            );
          } catch (persistError) {
            this.markPendingAfterCommit(event.eventId, "durable");
            throw persistError;
          }
        }
        this.pendingAfterCommit.delete(event.eventId);
      }
      this.pendingEpochChanges.delete(event.eventId);
    }

    const ackResult = await this.ackWithBoundedRetry(event);
    return {
      outcome: result,
      daemonEpoch: event.daemonEpoch,
      throughSeq: event.seq,
      ...(afterCommitSkipped ? { afterCommitSkipped: true, afterCommitErrorClass } : {}),
      ...(!ackResult.acked ? { ackSkipped: true, ackErrorClass: ackResult.errorClass } : {}),
    };
  }

  /**
   * A daemon-declared gap is a loss boundary: the daemon evicted events afterSeq+1..throughSeq
   * and will never replay them. It resends the same gap until it is ACKed at or past throughSeq,
   * so refusing it stalls both sides forever (T-1004). Accept it when it starts at or before our
   * cursor (no unreported event is skipped): move the cursor to throughSeq, ACK it, and report
   * `lossAccepted` so the service can backfill authoritative state the lost events carried.
   */
  private async handleDeclaredGap(gap: {
    daemonEpoch: string;
    afterSeq?: number;
    throughSeq?: number;
    reason: string;
    recordedAt?: number;
  }): Promise<ProjectionFrameOutcome> {
    const recordedAt = gap.recordedAt ?? this.now();
    const { afterSeq, throughSeq } = gap;
    const bounded =
      Number.isSafeInteger(afterSeq)
      && Number.isSafeInteger(throughSeq)
      && afterSeq! >= 0
      && throughSeq! > afterSeq!;
    if (!bounded || await isRetiredDurableProjectionEpoch(this.db, "daemon", gap.daemonEpoch)) {
      recordInMemoryProjectionGap(this.db, { ...gap, recordedAt });
      return { outcome: "gap" };
    }
    const cursor = await readDurableProjectionCursor(this.db, "daemon");
    const sameEpoch = cursor?.daemonEpoch === gap.daemonEpoch;
    const cursorSeq = sameEpoch ? cursor!.throughSeq : 0;
    if (sameEpoch && throughSeq! <= cursorSeq) {
      // Already accepted (reconnect replay) or stale. Re-ACK so the daemon drops its pending gap.
      await this.ackBoundary(gap.daemonEpoch, throughSeq!);
      return { outcome: "duplicate", daemonEpoch: gap.daemonEpoch, throughSeq: cursorSeq };
    }
    if (afterSeq! > cursorSeq) {
      // Events cursorSeq+1..afterSeq were never declared lost; wait for their replay.
      recordInMemoryProjectionGap(this.db, { ...gap, recordedAt });
      return { outcome: "gap" };
    }
    recordInMemoryProjectionGap(this.db, {
      daemonEpoch: gap.daemonEpoch,
      afterSeq: afterSeq!,
      throughSeq: throughSeq!,
      reason: gap.reason,
      recordedAt,
    });
    await advanceDurableProjectionCursor(
      this.db,
      "daemon",
      {
        eventId: `gap:${gap.daemonEpoch}:${afterSeq}:${throughSeq}`,
        daemonEpoch: gap.daemonEpoch,
        seq: throughSeq!,
        occurredAt: recordedAt,
      },
      recordedAt,
    );
    const acked = await this.ackBoundary(gap.daemonEpoch, throughSeq!);
    return {
      outcome: "gap",
      lossAccepted: true,
      daemonEpoch: gap.daemonEpoch,
      throughSeq: throughSeq!,
      ...(!acked.acked ? { ackSkipped: true, ackErrorClass: acked.errorClass } : {}),
    };
  }

  private async ackBoundary(
    daemonEpoch: string,
    throughSeq: number,
  ): Promise<{ acked: boolean; errorClass?: SafeStatusErrorClass }> {
    try {
      await this.transport.ack({ daemonEpoch, throughSeq });
      return { acked: true };
    } catch (error) {
      // The cursor is durable; the next event's cumulative ACK supersedes this one.
      return { acked: false, errorClass: sanitizeStatusErrorClass(error, "projection_error") };
    }
  }

  private async ackWithBoundedRetry(
    event: CanonicalProjectionEvent,
  ): Promise<{ acked: boolean; errorClass?: SafeStatusErrorClass }> {
    const ackKey = `${event.daemonEpoch}:${event.seq}:${event.eventId}`;
    try {
      await this.transport.ack({
        daemonEpoch: event.daemonEpoch,
        throughSeq: event.seq,
      });
      this.ackFailures.delete(ackKey);
      return { acked: true };
    } catch (error) {
      const transient = isTransientAckError(error);
      const attempts = (this.ackFailures.get(ackKey) ?? 0) + 1;
      if (transient && attempts <= this.maxAckRetries) {
        setBoundedMapEntry(this.ackFailures, ackKey, attempts, MAX_PENDING_AFTER_COMMIT);
        throw error;
      }
      this.ackFailures.delete(ackKey);
      const errorClass = this.recordSkippedFailure("transport.ack", event, attempts, error);
      return { acked: false, errorClass };
    }
  }

  private recordSkippedFailure(
    stage: "afterCommit" | "transport.ack",
    event: CanonicalProjectionEvent,
    attempts: number,
    error: unknown,
  ): SafeStatusErrorClass {
    const errorClass = sanitizeStatusErrorClass(error, "projection_error");
    const diagnostic = formatErrorForLog(error, {
      component: "projection",
      operation: stage,
      entityId: event.eventId,
      seq: event.seq,
      fallbackClass: "projection_error",
    });
    process.stderr.write(
      `[gateway:projection] skipping ${stage} failure after ${attempts} attempt(s): ${diagnostic}\n`,
    );
    const failure: ProjectionSkippedFailure = {
      stage,
      eventId: event.eventId,
      daemonEpoch: event.daemonEpoch,
      seq: event.seq,
      attempts,
      errorClass,
      diagnostic,
      skippedAt: this.now(),
    };
    if (stage === "afterCommit") {
      this.skippedAfterCommit += 1;
    } else {
      this.skippedAck += 1;
    }
    this.lastSkipped = failure;
    this.options.onSkippedFailure?.(failure);
    return errorClass;
  }

  private markPendingAfterCommit(eventId: string, source: "durable" | "memory" = "memory"): void {
    if (
      !this.pendingAfterCommit.has(eventId)
      && this.pendingAfterCommit.size >= MAX_PENDING_AFTER_COMMIT
    ) {
      for (const [key, entrySource] of this.pendingAfterCommit) {
        if (entrySource === "memory") {
          this.pendingAfterCommit.delete(key);
          break;
        }
      }
    }
    this.pendingAfterCommit.set(eventId, source);
  }

  private async bestEffortRecordTransientFailure(
    eventId: string,
    errorClass: SafeStatusErrorClass,
  ): Promise<void> {
    try {
      await recordAfterCommitObligationFailure(
        this.db,
        eventId,
        "pending",
        errorClass,
        this.now(),
      );
    } catch (secondaryError) {
      // Caller always rethrows the primary transient error without ACKing; preserve row on secondary write fault.
      process.stderr.write(
        `[gateway:projection] persist transient afterCommit obligation metadata: ${formatErrorForLog(
          secondaryError,
          {
            component: "projection",
            operation: "afterCommit.obligation",
            entityId: eventId,
            fallbackClass: "projection_error",
          },
        )}\n`,
      );
    }
  }

  private async quarantineAndSettle(
    event: CanonicalProjectionEvent,
    error: string,
  ): Promise<void> {
    const quarantinedAt = this.now();
    recordInMemoryProjectionQuarantine(this.db, {
      eventId: event.eventId,
      daemonEpoch: event.daemonEpoch,
      seq: event.seq,
      frameJson: JSON.stringify(event),
      error,
      quarantinedAt,
    });
    await advanceDurableProjectionCursor(this.db, "daemon", event, quarantinedAt);
    process.stderr.write(
      `[gateway:projection] quarantined frame event_id=${event.eventId} seq=${event.seq}: ${error}\n`,
    );
    await this.ackWithBoundedRetry(event);
  }

  private async quarantine(event: unknown, error: string): Promise<void> {
    const candidate = event && typeof event === "object"
      ? event as Record<string, unknown>
      : {};
    const quarantinedAt = this.now();
    const eventId = typeof candidate.eventId === "string" && candidate.eventId
      ? candidate.eventId
      : `malformed:${quarantinedAt}`;
    recordInMemoryProjectionQuarantine(this.db, {
      eventId,
      daemonEpoch: typeof candidate.daemonEpoch === "string" ? candidate.daemonEpoch : null,
      seq: typeof candidate.seq === "number" ? candidate.seq : null,
      frameJson: JSON.stringify(event),
      error,
      quarantinedAt,
    });
    process.stderr.write(
      `[gateway:projection] quarantined malformed frame event_id=${eventId}: ${error}\n`,
    );
  }
}

function extractDurableEvent(
  frame: Extract<ProjectionFrame, { t: "durable.event" | "raw.durable" }>,
): unknown {
  if (frame.event && typeof frame.event === "object") return frame.event;
  return {
    eventId: frame.eventId,
    daemonEpoch: frame.daemonEpoch,
    seq: frame.seq,
    occurredAt: frame.occurredAt,
    kind: frame.kind,
    version: frame.version ?? 1,
    payload: frame.payload,
  };
}

function isProjectionEvent(value: unknown): value is CanonicalProjectionEvent {
  if (!value || typeof value !== "object" || Array.isArray(value)) return false;
  const event = value as Record<string, unknown>;
  return typeof event.eventId === "string"
    && event.eventId.length > 0
    && typeof event.daemonEpoch === "string"
    && event.daemonEpoch.length > 0
    && Number.isInteger(event.seq)
    && Number(event.seq) >= 0
    && typeof event.occurredAt === "number"
    && typeof event.kind === "string"
    && typeof event.version === "number";
}
