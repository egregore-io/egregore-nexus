import type { Client, Row, Transaction } from "@libsql/client";

import type { CanonicalProjectionEvent } from "../../projection/apply";

export type AfterCommitObligationState = "pending" | "failed";

export interface AfterCommitObligationRecord {
  eventId: string;
  daemonEpoch: string;
  seq: number;
  kind: string;
  messageId: string | null;
  event: CanonicalProjectionEvent;
  state: AfterCommitObligationState;
  attempts: number;
  lastError: string | null;
  createdAt: number;
  updatedAt: number;
}

export interface AfterCommitObligationCursor {
  createdAt: number;
  seq: number;
  eventId: string;
}

export interface ListAfterCommitObligationsOptions {
  states?: readonly AfterCommitObligationState[];
  kind?: string;
  limit?: number;
  after?: AfterCommitObligationCursor;
}

export interface AfterCommitObligationSummary {
  pendingCount: number;
  failedCount: number;
  lastFailedErrorClass: string | null;
  lastFailedAt: number | null;
}

type SqlExecutor = Pick<Client, "execute"> | Pick<Transaction, "execute">;

export const DEFAULT_AFTER_COMMIT_OBLIGATION_PAGE_SIZE = 500;
const DEFAULT_LIST_LIMIT = DEFAULT_AFTER_COMMIT_OBLIGATION_PAGE_SIZE;

/**
 * Durably record a post-commit projection obligation inside the SAME canonical commit
 * transaction as `bus_messages` / `projection_events` / `projection_cursors`.
 */
export async function enqueueAfterCommitObligation(
  tx: SqlExecutor,
  event: CanonicalProjectionEvent,
  messageId: string | null,
  createdAt = event.occurredAt,
): Promise<void> {
  await tx.execute({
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

export async function getAfterCommitObligation(
  db: SqlExecutor,
  eventId: string,
): Promise<AfterCommitObligationRecord | null> {
  const result = await db.execute({
    sql: `SELECT event_id, daemon_epoch, seq, kind, message_id, event_json,
                 state, attempts, last_error, created_at, updated_at
          FROM gateway_after_commit_obligations
          WHERE event_id = ? LIMIT 1`,
    args: [eventId],
  });
  const row = result.rows[0];
  return row ? mapObligation(row) : null;
}

export async function listAfterCommitObligations(
  db: SqlExecutor,
  options: ListAfterCommitObligationsOptions = {},
): Promise<AfterCommitObligationRecord[]> {
  const { where, args } = buildListObligationsWhere(options);
  const limit = boundedLimit(options.limit);
  args.push(limit);

  const result = await db.execute({
    sql: `SELECT event_id, daemon_epoch, seq, kind, message_id, event_json,
                 state, attempts, last_error, created_at, updated_at
          FROM gateway_after_commit_obligations
          ${where}
          ORDER BY created_at, seq, event_id
          LIMIT ?`,
    args,
  });
  return result.rows.map(mapObligation);
}

export async function listAfterCommitObligationEventIds(
  db: SqlExecutor,
  options: ListAfterCommitObligationsOptions = {},
): Promise<string[]> {
  const { where, args } = buildListObligationsWhere(options);
  const limit = boundedLimit(options.limit);
  args.push(limit);

  const result = await db.execute({
    sql: `SELECT event_id
          FROM gateway_after_commit_obligations
          ${where}
          ORDER BY created_at, seq, event_id
          LIMIT ?`,
    args,
  });
  return result.rows.map((row) => String(row.event_id));
}

export async function summarizeAfterCommitObligations(
  db: SqlExecutor,
  options: { kind?: string } = {},
): Promise<AfterCommitObligationSummary> {
  const clauses: string[] = [];
  const args: string[] = [];
  if (options.kind !== undefined) {
    clauses.push("kind = ?");
    args.push(options.kind);
  }
  const where = clauses.length > 0 ? `WHERE ${clauses.join(" AND ")}` : "";
  const countsResult = await db.execute({
    sql: `SELECT
            COALESCE(SUM(CASE WHEN state = 'pending' THEN 1 ELSE 0 END), 0) AS pending_count,
            COALESCE(SUM(CASE WHEN state = 'failed' THEN 1 ELSE 0 END), 0) AS failed_count
          FROM gateway_after_commit_obligations
          ${where}`,
    args,
  });
  const countsRow = countsResult.rows[0];
  const pendingCount = Number(countsRow?.pending_count ?? 0);
  const failedCount = Number(countsRow?.failed_count ?? 0);
  if (failedCount === 0) {
    return {
      pendingCount,
      failedCount: 0,
      lastFailedErrorClass: null,
      lastFailedAt: null,
    };
  }

  const failedClauses = ["state = 'failed'"];
  const failedArgs: string[] = [];
  if (options.kind !== undefined) {
    failedClauses.push("kind = ?");
    failedArgs.push(options.kind);
  }
  const latestFailedResult = await db.execute({
    sql: `SELECT last_error, updated_at
          FROM gateway_after_commit_obligations
          WHERE ${failedClauses.join(" AND ")}
          ORDER BY updated_at DESC, created_at DESC, seq DESC, event_id DESC
          LIMIT 1`,
    args: failedArgs,
  });
  const latestFailed = latestFailedResult.rows[0];
  return {
    pendingCount,
    failedCount,
    lastFailedErrorClass:
      latestFailed?.last_error === null || latestFailed?.last_error === undefined
        ? null
        : String(latestFailed.last_error),
    lastFailedAt:
      latestFailed?.updated_at === null || latestFailed?.updated_at === undefined
        ? null
        : Number(latestFailed.updated_at),
  };
}

export async function countAfterCommitObligations(
  db: SqlExecutor,
  options: { states?: readonly AfterCommitObligationState[]; kind?: string } = {},
): Promise<number> {
  const states = normalizeStates(options.states);
  const clauses: string[] = [];
  const args: string[] = [];
  if (states.length > 0) {
    clauses.push(`state IN (${states.map(() => "?").join(", ")})`);
    args.push(...states);
  }
  if (options.kind !== undefined) {
    clauses.push("kind = ?");
    args.push(options.kind);
  }
  const where = clauses.length > 0 ? `WHERE ${clauses.join(" AND ")}` : "";
  const result = await db.execute({
    sql: `SELECT COUNT(*) AS count FROM gateway_after_commit_obligations ${where}`,
    args,
  });
  return Number(result.rows[0]?.count ?? 0);
}

/**
 * Record an admission/post-commit failure without deleting the durable obligation.
 * `errorClass` MUST be a bounded allowlisted diagnostic token (never raw secrets).
 */
export async function recordAfterCommitObligationFailure(
  db: SqlExecutor,
  eventId: string,
  state: AfterCommitObligationState,
  errorClass: string,
  updatedAt: number,
): Promise<void> {
  await db.execute({
    sql: `UPDATE gateway_after_commit_obligations
          SET state = ?, attempts = attempts + 1, last_error = ?, updated_at = ?
          WHERE event_id = ?`,
    args: [state, errorClass, updatedAt, eventId],
  });
}

export async function settleAfterCommitObligation(
  db: SqlExecutor,
  eventId: string,
): Promise<boolean> {
  const result = await db.execute({
    sql: "DELETE FROM gateway_after_commit_obligations WHERE event_id = ?",
    args: [eventId],
  });
  return result.rowsAffected > 0;
}

export async function settleAfterCommitObligationByMessageId(
  db: SqlExecutor,
  messageId: string,
): Promise<boolean> {
  const result = await db.execute({
    sql: "DELETE FROM gateway_after_commit_obligations WHERE message_id = ?",
    args: [messageId],
  });
  return result.rowsAffected > 0;
}

function buildListObligationsWhere(
  options: ListAfterCommitObligationsOptions,
): { where: string; args: Array<string | number> } {
  const states = normalizeStates(options.states);
  const clauses: string[] = [];
  const args: Array<string | number> = [];

  if (states.length > 0) {
    clauses.push(`state IN (${states.map(() => "?").join(", ")})`);
    args.push(...states);
  }
  if (options.kind !== undefined) {
    clauses.push("kind = ?");
    args.push(options.kind);
  }
  if (options.after !== undefined) {
    clauses.push(
      "(created_at > ? OR (created_at = ? AND (seq > ? OR (seq = ? AND event_id > ?))))",
    );
    args.push(
      options.after.createdAt,
      options.after.createdAt,
      options.after.seq,
      options.after.seq,
      options.after.eventId,
    );
  }
  return {
    where: clauses.length > 0 ? `WHERE ${clauses.join(" AND ")}` : "",
    args,
  };
}

function normalizeStates(
  states?: readonly AfterCommitObligationState[],
): AfterCommitObligationState[] {
  if (!states || states.length === 0) return [];
  return [...new Set(states)];
}

function boundedLimit(limit?: number): number {
  if (limit === undefined) return DEFAULT_LIST_LIMIT;
  return Number.isSafeInteger(limit) && limit > 0
    ? Math.min(limit, 1000)
    : DEFAULT_LIST_LIMIT;
}

function mapObligation(row: Row): AfterCommitObligationRecord {
  const rawState = String(row.state);
  const state: AfterCommitObligationState = rawState === "failed" ? "failed" : "pending";
  return {
    eventId: String(row.event_id),
    daemonEpoch: String(row.daemon_epoch),
    seq: Number(row.seq),
    kind: String(row.kind),
    messageId: row.message_id === null || row.message_id === undefined
      ? null
      : String(row.message_id),
    event: JSON.parse(String(row.event_json)) as CanonicalProjectionEvent,
    state,
    attempts: Number(row.attempts ?? 0),
    lastError: row.last_error === null || row.last_error === undefined
      ? null
      : String(row.last_error),
    createdAt: Number(row.created_at),
    updatedAt: Number(row.updated_at),
  };
}
