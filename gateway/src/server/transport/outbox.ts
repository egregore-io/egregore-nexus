import { createHash } from "node:crypto";

import type { Client, Row, Transaction } from "@libsql/client";

import { logImEvent } from "@server/im/db";
import { currentTraceId, emitGatewayLog, mintTraceId } from "@server/logging/nexusLogsDb";
import { mirrorAccountsForThread } from "@server/im/mirror";
import { messageRoutingFacts, resolveSendingAccount } from "@server/im/outboundRouting";

export interface TransportMessageRow {
  messageId: string;
  kind: string;
  toName?: string;
  threadId?: string;
  body: string;
  createdAt: number;
}

export interface TransportObligation {
  obligationId: string;
  messageId: string;
  provider: string;
  externalChatId: string;
  laneKind: "thread" | "dm";
  laneName: string;
  /** The ONE account that sends this row; '' for a legacy manifest-level transport. */
  accountId: string;
  threadRef?: string;
  text: string;
  state: "pending" | "delivered" | "rejected" | "uncertain";
  /** Handed to a protocol-2 adapter at this time; outcome not yet known. */
  attemptedAt?: number;
  externalMessageId?: string;
  createdAt: number;
  settledAt?: number;
}

type SqlExecutor = Pick<Client, "execute"> | Pick<Transaction, "execute">;
type OutboxWakeListener = () => void;
const wakeListeners = new Set<OutboxWakeListener>();

export function onTransportOutboxWake(listener: OutboxWakeListener): () => void {
  wakeListeners.add(listener);
  return () => wakeListeners.delete(listener);
}

export function notifyTransportOutbox(): void {
  for (const listener of [...wakeListeners]) listener();
}

export function obligationIdFor(
  messageId: string,
  provider: string,
  externalChatId: string,
  accountId = "",
): string {
  // Legacy ('' account) ids are unchanged, so rows queued by a released binary still dedupe.
  const canonical = accountId
    ? JSON.stringify({ accountId, externalChatId, messageId, provider })
    : JSON.stringify({ externalChatId, messageId, provider });
  return `ob_${createHash("sha256").update(canonical, "utf8").digest("hex").slice(0, 24)}`;
}

/** The sole durable producer for external transport delivery obligations. */
export async function enqueueObligationsForMessage(
  db: SqlExecutor,
  message: TransportMessageRow,
): Promise<number> {
  const lane = await outboundLane(db, message);
  if (!lane) return 0;
  const chats = await db.execute({
    sql: `SELECT provider, external_chat_id, account_id
          FROM gateway_transport_lane_bindings
          WHERE lane_kind = ? AND lane_name = ?
          ORDER BY provider, external_chat_id, account_id`,
    args: [lane.kind, lane.name],
  });
  // Mirroring relay accounts (design 8) give a thread with no binding on their provider a
  // room-pending row ('' chat); the host resolves the room through the adapter at drain time.
  const mirrors = lane.kind === "thread"
    ? await mirrorAccountsForThread(db, lane.name, new Set(chats.rows.map((row) => String(row.provider))))
    : [];
  if (chats.rows.length === 0 && mirrors.length === 0) {
    emitGatewayLog({
      level: "debug",
      component: "gateway",
      event: "gateway.transport.no_route",
      summary: `transport.no_route for ${lane.kind}:${lane.name}`,
      outcome: "skip",
      trace_id: currentTraceId() ?? mintTraceId(),
      client_message_id: message.messageId,
      data: {
        code: "transport.no_route",
        messageId: message.messageId,
        laneKind: lane.kind,
        laneName: lane.name,
      },
    });
    return 0;
  }

  const facts = await messageRoutingFacts(db, message.messageId);
  let inserted = 0;
  for (const row of chats.rows) {
    const provider = String(row.provider);
    const externalChatId = String(row.external_chat_id);
    // Loop filter: an inbound IM message is never echoed back into the chat it came from.
    if (facts.origin && facts.origin.provider === provider && facts.origin.chatId === externalChatId) continue;
    const route = await resolveSendingAccount(db, {
      provider,
      externalChatId,
      laneKind: lane.kind,
      bindingAccountId: String(row.account_id ?? ""),
      fromAgentId: facts.fromAgentId,
    });
    if (route.kind === "skip") {
      await logImEvent(db, route.code === "im.room_inbound_only" ? "debug" : "warn", route.code, {
        messageId: message.messageId,
        provider,
        chatId: externalChatId,
        laneKind: lane.kind,
        laneName: lane.name,
        fromAgentId: facts.fromAgentId,
      }, message.createdAt);
      continue;
    }
    const result = await db.execute({
      sql: `INSERT OR IGNORE INTO gateway_transport_outbox
            (obligation_id, message_id, provider, external_chat_id, lane_kind,
             lane_name, text, state, created_at, account_id)
            VALUES (?, ?, ?, ?, ?, ?, ?, 'pending', ?, ?)`,
      args: [
        obligationIdFor(message.messageId, provider, externalChatId, route.accountId),
        message.messageId,
        provider,
        externalChatId,
        lane.kind,
        lane.name,
        message.body,
        message.createdAt,
        route.accountId,
      ],
    });
    inserted += result.rowsAffected;
  }
  for (const account of mirrors) {
    // An IM message is never echoed back to its own provider (its thread already has a room).
    if (facts.origin && facts.origin.provider === account.provider) continue;
    const result = await db.execute({
      sql: `INSERT OR IGNORE INTO gateway_transport_outbox
            (obligation_id, message_id, provider, external_chat_id, lane_kind,
             lane_name, text, state, created_at, account_id)
            VALUES (?, ?, ?, '', 'thread', ?, ?, 'pending', ?, ?)`,
      args: [
        obligationIdFor(message.messageId, account.provider, "", account.accountId),
        message.messageId,
        account.provider,
        lane.name,
        message.body,
        message.createdAt,
        account.accountId,
      ],
    });
    inserted += result.rowsAffected;
  }
  return inserted;
}

/** Pending rows for ONE sending account; '' is the legacy manifest-level transport. */
export async function listPendingObligations(
  db: SqlExecutor,
  provider: string,
  limit: number,
  accountId = "",
): Promise<TransportObligation[]> {
  const bounded = Math.max(1, Math.min(256, Math.trunc(limit)));
  const rows = await db.execute({
    sql: `SELECT * FROM gateway_transport_outbox
          WHERE provider = ? AND account_id = ? AND state = 'pending'
          ORDER BY created_at, obligation_id LIMIT ?`,
    args: [provider, accountId, bounded],
  });
  return rows.rows.map(mapObligation);
}

export async function settleObligation(
  db: SqlExecutor,
  obligationId: string,
  externalMessageId: string,
  settledAt = Date.now(),
): Promise<boolean> {
  const result = await db.execute({
    sql: `UPDATE gateway_transport_outbox
          SET state = 'delivered', external_message_id = ?, settled_at = ?
          WHERE obligation_id = ? AND state = 'pending'`,
    args: [externalMessageId, settledAt, obligationId],
  });
  return result.rowsAffected > 0;
}

/** Settle a row the `im.outbound` seam rejected (lane 3c); it is never sent. */
export async function rejectObligation(
  db: SqlExecutor,
  obligationId: string,
  settledAt = Date.now(),
): Promise<boolean> {
  const result = await db.execute({
    sql: `UPDATE gateway_transport_outbox SET state = 'rejected', settled_at = ?
          WHERE obligation_id = ? AND state = 'pending'`,
    args: [settledAt, obligationId],
  });
  return result.rowsAffected > 0;
}

/** Record that this row is being handed to an adapter (before the frame is written). */
export async function markObligationAttempted(
  db: SqlExecutor,
  obligationId: string,
  attemptedAt = Date.now(),
): Promise<boolean> {
  const result = await db.execute({
    sql: `UPDATE gateway_transport_outbox SET attempted_at = ?
          WHERE obligation_id = ? AND state = 'pending' AND attempted_at IS NULL`,
    args: [attemptedAt, obligationId],
  });
  return result.rowsAffected > 0;
}

/** The adapter proved the attempt had no effect (explicit retryable rejection): retry later. */
export async function clearObligationAttempt(db: SqlExecutor, obligationId: string): Promise<boolean> {
  const result = await db.execute({
    sql: `UPDATE gateway_transport_outbox SET attempted_at = NULL
          WHERE obligation_id = ? AND state = 'pending'`,
    args: [obligationId],
  });
  return result.rowsAffected > 0;
}

/**
 * The outcome of an attempt is unknown (the request may have been applied before a disconnect,
 * or the adapter/host stopped mid-attempt). Settle it honestly; it is never replayed.
 */
export async function settleObligationUncertain(
  db: SqlExecutor,
  obligationId: string,
  settledAt = Date.now(),
): Promise<boolean> {
  const result = await db.execute({
    sql: `UPDATE gateway_transport_outbox SET state = 'uncertain', settled_at = ?
          WHERE obligation_id = ? AND state = 'pending'`,
    args: [settledAt, obligationId],
  });
  return result.rowsAffected > 0;
}

async function outboundLane(
  db: SqlExecutor,
  message: TransportMessageRow,
): Promise<{ kind: "thread" | "dm"; name: string } | undefined> {
  if (message.kind === "thread") {
    let name = message.toName?.trim();
    if (!name && message.threadId) {
      const thread = await db.execute({
        sql: "SELECT name FROM core_shared_threads_v1 WHERE thread_id = ? LIMIT 1",
        args: [message.threadId],
      });
      if (thread.rows[0]?.name) name = String(thread.rows[0].name);
    }
    return name ? { kind: "thread", name } : undefined;
  }
  if (message.kind === "dm") {
    const name = message.toName?.trim();
    return name ? { kind: "dm", name } : undefined;
  }
  return undefined;
}

function mapObligation(row: Row): TransportObligation {
  return {
    obligationId: String(row.obligation_id),
    messageId: String(row.message_id),
    provider: String(row.provider),
    externalChatId: String(row.external_chat_id),
    laneKind: String(row.lane_kind) as "thread" | "dm",
    laneName: String(row.lane_name),
    accountId: String(row.account_id ?? ""),
    threadRef: optionalString(row.thread_ref),
    text: String(row.text),
    state: String(row.state) as TransportObligation["state"],
    externalMessageId: optionalString(row.external_message_id),
    createdAt: Number(row.created_at),
    settledAt: optionalNumber(row.settled_at),
    attemptedAt: optionalNumber(row.attempted_at),
  };
}

function optionalString(value: unknown): string | undefined {
  return value === null || value === undefined ? undefined : String(value);
}

function optionalNumber(value: unknown): number | undefined {
  return value === null || value === undefined ? undefined : Number(value);
}
