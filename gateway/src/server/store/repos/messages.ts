import type { Client, Row } from "@libsql/client";

import { isClientMessageId } from "@server/messagePost/validate";
import type { GatewayChangeBus } from "../changeBus";

export interface CanonicalGatewayMessage {
  messageId: string;
  kind: string;
  fromName?: string;
  fromAgentId?: string;
  toName?: string;
  toAgentId?: string;
  threadId?: string;
  topic?: string;
  summary?: string;
  body: string;
  provenance: Record<string, unknown>;
  createdAt: number;
  autoReply?: boolean;
  /** Origin correlation; exposed on history only after proving row authorship. */
  clientMessageId?: string;
  metadata?: Record<string, unknown>;
}

export interface OperatorFailureTarget {
  agentId?: string;
  qualifiedName?: string;
}

export type CanonicalMessageTarget =
  | { threadId: string }
  | { threadName: string }
  | { toAgentId: string }
  | { dmAgentId: string; dmName?: string; callerName: string; callerAgentId?: string }
  | {
      dmName: string;
      callerName: string;
      callerAgentId?: string;
      operatorFailureTarget?: OperatorFailureTarget;
    }
  | { topic: string };

export interface MessagePageOptions {
  limit: number;
  before?: string;
  after?: string;
}

export interface CanonicalMessagePage {
  messages: CanonicalGatewayMessage[];
  before?: string;
  after?: string;
  rebased: boolean;
}

interface MessageCursor {
  v: 1;
  at: number;
  id: string;
}

export function encodeMessageCursor(createdAt: number, messageId: string): string {
  return Buffer.from(JSON.stringify({ v: 1, at: createdAt, id: messageId })).toString(
    "base64url",
  );
}

function decodeMessageCursor(value: string): MessageCursor | null {
  try {
    const decoded = JSON.parse(Buffer.from(value, "base64url").toString("utf8")) as Partial<MessageCursor>;
    if (
      decoded.v !== 1 ||
      typeof decoded.at !== "number" ||
      !Number.isFinite(decoded.at) ||
      typeof decoded.id !== "string" ||
      decoded.id.length === 0
    ) {
      return null;
    }
    return decoded as MessageCursor;
  } catch {
    return null;
  }
}

interface TargetClause {
  sql: string;
  args: string[];
  key: string;
}

function targetClause(target: CanonicalMessageTarget): TargetClause {
  if ("threadId" in target) {
    return { sql: "thread_id = ?", args: [target.threadId], key: `thread:${target.threadId}` };
  }
  if ("threadName" in target) {
    return {
      sql: "kind = 'thread' AND to_name = ?",
      args: [target.threadName],
      key: `thread-name:${target.threadName}`,
    };
  }
  if ("toAgentId" in target) {
    return { sql: "to_agent_id = ?", args: [target.toAgentId], key: `dm:${target.toAgentId}` };
  }
  if ("dmAgentId" in target) {
    const dmToClause = target.dmName
      ? "(to_agent_id = ? OR (to_agent_id IS NULL AND to_name = ?))"
      : "to_agent_id = ?";
    const dmFromClause = target.dmName
      ? "(from_agent_id = ? OR (from_agent_id IS NULL AND from_name = ?))"
      : "from_agent_id = ?";
    const dmArgs = target.dmName ? [target.dmAgentId, target.dmName] : [target.dmAgentId];
    if (target.callerAgentId) {
      return {
        sql: `kind = 'dm' AND (
              (${dmToClause} AND (from_agent_id = ? OR (from_agent_id IS NULL AND from_name = ?)))
              OR (${dmFromClause} AND (to_agent_id = ? OR (to_agent_id IS NULL AND to_name = ?)))
            )`,
        args: [
          ...dmArgs,
          target.callerAgentId,
          target.callerName,
          ...dmArgs,
          target.callerAgentId,
          target.callerName,
        ],
        key: `dm:${target.dmAgentId}:with-id:${target.callerAgentId}`,
      };
    }
    return {
      sql: `kind = 'dm' AND ((from_name = ? AND ${dmToClause})
            OR (${dmFromClause} AND to_name = ?))`,
      args: [
        target.callerName,
        ...dmArgs,
        ...dmArgs,
        target.callerName,
      ],
      key: `dm:${target.dmAgentId}:with:${target.callerName}`,
    };
  }
  if ("dmName" in target) {
    const baseSql = target.callerAgentId
      ? `((to_name = ? AND (from_agent_id = ? OR (from_agent_id IS NULL AND from_name = ?)))
            OR (from_name = ? AND (to_agent_id = ? OR (to_agent_id IS NULL AND to_name = ?))))`
      : `((from_name = ? AND to_name = ?)
            OR (from_name = ? AND to_name = ?))`;
    const baseArgs = target.callerAgentId
      ? [
          target.dmName,
          target.callerAgentId,
          target.callerName,
          target.dmName,
          target.callerAgentId,
          target.callerName,
        ]
      : [
          target.callerName,
          target.dmName,
          target.dmName,
          target.callerName,
        ];
    const failure = target.operatorFailureTarget;
    if (failure?.agentId || failure?.qualifiedName) {
      const failurePredicate = target.callerAgentId
        ? `from_name = 'peer.delivery.failure' AND from_agent_id IS NULL
            AND (to_agent_id = ? OR (to_agent_id IS NULL AND to_name = ?))
            AND json_extract(provenance_json, '$.kind') = 'notification'
            AND json_extract(provenance_json, '$.locality') = 'trusted'`
        : `from_name = 'peer.delivery.failure' AND from_agent_id IS NULL
            AND to_name = ? AND to_agent_id IS NULL
            AND json_extract(provenance_json, '$.kind') = 'notification'
            AND json_extract(provenance_json, '$.locality') = 'trusted'`;
      const failureRecipientArgs = target.callerAgentId
        ? [target.callerAgentId, target.callerName]
        : [target.callerName];
      if (failure.agentId && !failure.qualifiedName) {
        return {
          sql: `kind = 'dm' AND (${baseSql}
            OR (${failurePredicate}
              AND (json_extract(metadata_json, '$.peerDeliveryFailure.failedRecipientAgentId') = ?
                OR (json_extract(metadata_json, '$.peerDeliveryFailure.failedRecipientAgentId') IS NULL
                  AND json_valid(body)
                  AND json_extract(body, '$.failedRecipientAgentId') = ?))))`,
          args: [...baseArgs, ...failureRecipientArgs, failure.agentId, failure.agentId],
          key: `dm-name:${target.dmName}:with:${target.callerAgentId ?? target.callerName}`,
        };
      }
      const matchAgentId = failure.agentId ?? failure.qualifiedName!;
      const matchName = failure.qualifiedName ?? failure.agentId!;
      return {
        sql: `kind = 'dm' AND (${baseSql}
            OR (${failurePredicate}
              AND (json_extract(metadata_json, '$.peerDeliveryFailure.failedRecipientAgentId') = ?
                OR json_extract(metadata_json, '$.peerDeliveryFailure.failedRecipientName') = ?
                OR (json_extract(metadata_json, '$.peerDeliveryFailure.failedRecipientAgentId') IS NULL
                  AND json_valid(body)
                  AND json_extract(body, '$.failedRecipientAgentId') = ?))))`,
        args: [...baseArgs, ...failureRecipientArgs, matchAgentId, matchName, matchAgentId],
        key: `dm-name:${target.dmName}:with:${target.callerAgentId ?? target.callerName}`,
      };
    }
    return {
      sql: `kind = 'dm' AND ${baseSql}`,
      args: baseArgs,
      key: `dm-name:${target.dmName}:with:${target.callerAgentId ?? target.callerName}`,
    };
  }
  return { sql: "topic = ?", args: [target.topic], key: `topic:${target.topic}` };
}

function messageKeys(message: CanonicalGatewayMessage): string[] {
  const keys: string[] = [];
  if (message.threadId) keys.push(`thread:${message.threadId}`);
  if (message.toName && message.kind === "thread") keys.push(`thread-name:${message.toName}`);
  if (message.fromAgentId && message.kind === "dm") keys.push(`dm:${message.fromAgentId}`);
  if (message.toAgentId) keys.push(`dm:${message.toAgentId}`);
  if (message.fromName && message.kind === "dm") keys.push(`dm-name:${message.fromName}`);
  if (message.toName && message.kind === "dm") keys.push(`dm-name:${message.toName}`);
  if (message.topic) keys.push(`topic:${message.topic}`);
  return [...new Set(keys)];
}

export function publishCanonicalMessageKeys(
  changeBus: GatewayChangeBus | undefined,
  message: CanonicalGatewayMessage,
): void {
  if (!changeBus) return;
  for (const key of messageKeys(message)) changeBus.publish(key);
}

export async function insertCanonicalMessage(
  db: Pick<Client, "execute">,
  message: CanonicalGatewayMessage,
  changeBus?: GatewayChangeBus,
): Promise<"inserted" | "duplicate"> {
  const result = await db.execute({
    sql: `INSERT INTO gateway_peer_messages
          (message_id, kind, from_name, from_agent_id, to_name, to_agent_id,
           thread_id, topic, summary, body, provenance_json, metadata_json, created_at)
          VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
          ON CONFLICT(message_id) DO NOTHING`,
    args: [
      message.messageId,
      message.kind,
      message.fromName ?? null,
      message.fromAgentId ?? null,
      message.toName ?? null,
      message.toAgentId ?? null,
      message.threadId ?? null,
      message.topic ?? null,
      message.summary ?? null,
      message.body,
      JSON.stringify(message.provenance),
      serializeMetadata(message),
      message.createdAt,
    ],
  });
  if (result.rowsAffected === 0) return "duplicate";
  publishCanonicalMessageKeys(changeBus, message);
  return "inserted";
}

/**
 * Idempotently bind legacy pre-upgrade owner/operator peer DM rows in `gateway_peer_messages`
 * to the durable human owner `agentId` (T-1203).
 */
export async function backfillOwnerPeerMessageIds(
  db: Pick<Client, "execute">,
  ownerAgentId: string,
): Promise<void> {
  await db.execute({
    sql: `UPDATE gateway_peer_messages
          SET to_agent_id = ?
          WHERE kind = 'dm' AND to_agent_id IS NULL
            AND (
              (from_name = 'peer.delivery.failure' AND from_agent_id IS NULL)
              OR LOWER(COALESCE(to_name, '')) = 'operator'
            )`,
    args: [ownerAgentId],
  });
  await db.execute({
    sql: `UPDATE gateway_peer_messages
          SET from_agent_id = ?
          WHERE kind = 'dm' AND from_agent_id IS NULL
            AND provenance_json LIKE '%"kind":"human"%'`,
    args: [ownerAgentId],
  });
}

/** Update origin metadata/provenance on a mirrored peer DM message row. */
export async function updateCanonicalMessageOriginMeta(
  db: Pick<Client, "execute">,
  input: {
    messageId: string;
    metadata: Record<string, unknown>;
    provenance?: Record<string, unknown>;
  },
): Promise<void> {
  if (input.provenance) {
    await db.execute({
      sql: `UPDATE gateway_peer_messages
            SET provenance_json = ?, metadata_json = ?
            WHERE message_id = ?`,
      args: [JSON.stringify(input.provenance), JSON.stringify(input.metadata), input.messageId],
    });
  } else {
    await db.execute({
      sql: `UPDATE gateway_peer_messages
            SET metadata_json = ?
            WHERE message_id = ?`,
      args: [JSON.stringify(input.metadata), input.messageId],
    });
  }
}

export async function pageCanonicalMessages(
  db: Client,
  target: CanonicalMessageTarget,
  options: MessagePageOptions,
): Promise<CanonicalMessagePage> {
  const limit = Math.max(1, Math.min(200, Math.trunc(options.limit)));
  const clause = targetClause(target);
  const suppliedCursor = options.before ?? options.after;
  const fromOrigin = options.after === "origin";
  let cursor = suppliedCursor && !fromOrigin ? decodeMessageCursor(suppliedCursor) : null;

  if (suppliedCursor && !fromOrigin && cursor) {
    const anchor = await db.execute({
      sql: `SELECT 1 FROM gateway_peer_messages
            WHERE ${clause.sql} AND created_at = ? AND message_id = ? LIMIT 1`,
      args: [...clause.args, cursor.at, cursor.id],
    });
    if (anchor.rows.length === 0) cursor = null;
  }

  if (suppliedCursor && !fromOrigin && !cursor) {
    const latest = await latestPage(db, clause, limit);
    return toPage(latest, true);
  }

  if (options.before && cursor) {
    const result = await db.execute({
      sql: `SELECT * FROM gateway_peer_messages
            WHERE ${clause.sql}
              AND (created_at < ? OR (created_at = ? AND message_id < ?))
            ORDER BY created_at DESC, message_id DESC LIMIT ?`,
      args: [...clause.args, cursor.at, cursor.at, cursor.id, limit],
    });
    return toPage(result.rows.map(mapMessage).reverse(), false);
  }

  if (options.after && cursor) {
    const result = await db.execute({
      sql: `SELECT * FROM gateway_peer_messages
            WHERE ${clause.sql}
              AND (created_at > ? OR (created_at = ? AND message_id > ?))
            ORDER BY created_at ASC, message_id ASC LIMIT ?`,
      args: [...clause.args, cursor.at, cursor.at, cursor.id, limit],
    });
    return toPage(result.rows.map(mapMessage), false);
  }

  if (fromOrigin) {
    const result = await db.execute({
      sql: `SELECT * FROM gateway_peer_messages WHERE ${clause.sql}
            ORDER BY created_at ASC, message_id ASC LIMIT ?`,
      args: [...clause.args, limit],
    });
    return toPage(result.rows.map(mapMessage), false);
  }

  return toPage(await latestPage(db, clause, limit), false);
}

async function latestPage(
  db: Client,
  clause: TargetClause,
  limit: number,
): Promise<CanonicalGatewayMessage[]> {
  const result = await db.execute({
    sql: `SELECT * FROM gateway_peer_messages WHERE ${clause.sql}
          ORDER BY created_at DESC, message_id DESC LIMIT ?`,
    args: [...clause.args, limit],
  });
  return result.rows.map(mapMessage).reverse();
}

function toPage(messages: CanonicalGatewayMessage[], rebased: boolean): CanonicalMessagePage {
  const first = messages[0];
  const last = messages.at(-1);
  return {
    messages,
    before: first ? encodeMessageCursor(first.createdAt, first.messageId) : undefined,
    after: last ? encodeMessageCursor(last.createdAt, last.messageId) : undefined,
    rebased,
  };
}

function mapMessage(row: Row): CanonicalGatewayMessage {
  const metadata = parseMessageMetadata(row.metadata_json);
  const autoReply = metadata?.auto_reply === true || metadata?.autoReply === true;
  const clientMessageId = row.kind === "thread" ? metadata?.clientMessageId : undefined;
  return {
    messageId: String(row.message_id),
    kind: String(row.kind),
    fromName: optionalString(row.from_name),
    fromAgentId: optionalString(row.from_agent_id),
    toName: optionalString(row.to_name),
    toAgentId: optionalString(row.to_agent_id),
    threadId: optionalString(row.thread_id),
    topic: optionalString(row.topic),
    summary: optionalString(row.summary),
    body: String(row.body),
    provenance: JSON.parse(String(row.provenance_json)) as Record<string, unknown>,
    createdAt: Number(row.created_at),
    ...(autoReply ? { autoReply: true } : {}),
    ...(isClientMessageId(clientMessageId) ? { clientMessageId } : {}),
    ...(metadata && Object.keys(metadata).length > 0 ? { metadata } : {}),
  };
}

function parseMessageMetadata(value: unknown): Record<string, unknown> | undefined {
  if (typeof value !== "string" || !value.trim()) return undefined;
  try {
    const parsed = JSON.parse(value) as unknown;
    return parsed && typeof parsed === "object" && !Array.isArray(parsed)
      ? (parsed as Record<string, unknown>)
      : undefined;
  } catch {
    return undefined;
  }
}

function serializeMetadata(message: CanonicalGatewayMessage): string {
  const base = message.metadata ? { ...message.metadata } : {};
  if (message.autoReply) base.auto_reply = true;
  return JSON.stringify(base);
}

function optionalString(value: unknown): string | undefined {
  return value === null || value === undefined ? undefined : String(value);
}
