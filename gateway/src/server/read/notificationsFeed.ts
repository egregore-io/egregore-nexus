import type { Client } from "@libsql/client";
import type { DevicePrincipal } from "@server/api/http";
import { listProjectedRemoteAgents, type ProjectedRemoteAgentRow } from "@server/peer/store";
import { queryLocalMessagesPage, type LocalMessageIpcRow } from "@server/read/canonical";

export type NotificationSqlClient = Pick<Client, "execute"> & Partial<Pick<Client, "batch">>;

export const DEFAULT_NOTIFICATION_FEED_LIMIT = 50;
export const MAX_NOTIFICATION_FEED_LIMIT = 200;
export const MAX_NOTIFICATION_BODY_CHARS = 4_000;
export const MAX_NOTIFICATION_ERROR_CHARS = 300;
export const MAX_NOTIFICATION_READ_IDS = 200;
export const OPERATOR_READER_SCOPE = "operator";

const MAX_SOURCE_SCAN_ROWS = 1_000;

export type NotificationFeedKind = "notification" | "delivery_failure";
export type NotificationTargetKind = "agent" | "session" | "thread" | "dm";
export type NotificationDeliveryState = "delivered" | "error" | "unknown" | "pending";

export interface NotificationFeedItem {
  id: string;
  kind: NotificationFeedKind;
  source: string | null;
  topic: string | null;
  summary: string | null;
  body: string;
  when: number;
  targetKind: NotificationTargetKind;
  agentId: string | null;
  agentName: string | null;
  sessionId: string | null;
  threadId: string | null;
  node: string | null;
  deliveryState: NotificationDeliveryState;
  deliveryError: string | null;
  retryable: boolean;
  messageId: string | null;
  readAt: number | null;
  seen: boolean;
}

export interface NotificationFeedCounts {
  unread: number;
  needsAttention: number;
  byKind: {
    notification: number;
    delivery_failure: number;
  };
}

export interface NotificationFeedResponse {
  items: NotificationFeedItem[];
  nextBefore: number | null;
  hasMore: boolean;
  counts: NotificationFeedCounts;
}

export interface NotificationDeviceScope {
  allowedAgentIds: ReadonlySet<string>;
  allowedThreadIds: ReadonlySet<string>;
  allowedNames: ReadonlySet<string>;
}

export interface NotificationFeedQueryOptions {
  limit?: number;
  before?: number;
  agentId?: string;
  source?: string;
  kind?: NotificationFeedKind;
  needsAttention?: boolean;
  deviceScope?: NotificationDeviceScope;
  readerScope?: string;
}

export interface NotificationTargetEnrichment {
  targetKind: NotificationTargetKind;
  agentId?: string;
  agentName?: string;
  sessionId?: string;
  threadId?: string;
  node?: string;
  deliveryState?: NotificationDeliveryState;
  deliveryError?: string;
}

interface IdentityLookup {
  agentId: string;
  name: string | null;
  node: string | null;
}

interface FeedLookups {
  identityById: Map<string, IdentityLookup>;
  identityByName: Map<string, IdentityLookup>;
  sessionByAgentId: Map<string, string>;
  threadNameById: Map<string, string>;
  threadIdByName: Map<string, string>;
}

export function deliveryFailureItemId(
  messageId: string,
  recipientAgentId: string | null,
  recipientSessionId: string | null,
): string {
  const recipientKey = (recipientAgentId && recipientAgentId.trim())
    || (recipientSessionId && recipientSessionId.trim())
    || "unknown";
  return `df:${messageId}:${recipientKey}`;
}

/**
 * Resolve all agent IDs, thread IDs, and display names a paired device is
 * authorized to view notifications for. Fail-closed when no resources are granted.
 */
export async function resolveDeviceNotificationScope(
  client: NotificationSqlClient,
  dp: DevicePrincipal,
  isAllowed: (principal: DevicePrincipal, kind: "agent" | "thread", id: string) => boolean,
): Promise<NotificationDeviceScope> {
  const allowedAgentIds = new Set<string>();
  const allowedThreadIds = new Set<string>();
  const allowedNames = new Set<string>();

  for (const agentId of dp.resources.agentIds) {
    if (!isAllowed(dp, "agent", agentId)) continue;
    allowedAgentIds.add(agentId);
    const res = await client.execute({
      sql: "SELECT name FROM identities_directory_v1 WHERE agent_id = ? LIMIT 1",
      args: [agentId],
    });
    const name = res.rows[0]?.name;
    if (typeof name === "string" && name.trim()) {
      allowedNames.add(name.trim());
    }
  }

  if (allowedAgentIds.size > 0) {
    const remoteAgents = await loadRemoteAgentsSafe(client as Client);
    for (const remote of remoteAgents) {
      if (!allowedAgentIds.has(remote.agentId)) continue;
      if (remote.qualifiedName) allowedNames.add(remote.qualifiedName);
      if (remote.remoteName) allowedNames.add(remote.remoteName);
    }
  }

  for (const threadId of dp.resources.threadIds) {
    if (!isAllowed(dp, "thread", threadId)) continue;
    allowedThreadIds.add(threadId);
    const res = await client.execute({
      sql: "SELECT name FROM core_shared_threads_v1 WHERE thread_id = ? LIMIT 1",
      args: [threadId],
    });
    const name = res.rows[0]?.name;
    if (typeof name === "string" && name.trim()) {
      allowedNames.add(name.trim());
    }
  }

  return { allowedAgentIds, allowedThreadIds, allowedNames };
}

export function matchesDeviceNotificationScope(
  target: {
    agentId?: string | null;
    threadId?: string | null;
    routedTo?: readonly string[];
  },
  scope: NotificationDeviceScope,
): boolean {
  if (scope.allowedAgentIds.size === 0 && scope.allowedThreadIds.size === 0) {
    return false;
  }
  if (target.agentId && scope.allowedAgentIds.has(target.agentId)) return true;
  if (target.threadId && scope.allowedThreadIds.has(target.threadId)) return true;
  if (target.routedTo) {
    for (const token of target.routedTo) {
      if (
        scope.allowedAgentIds.has(token)
        || scope.allowedThreadIds.has(token)
        || scope.allowedNames.has(token)
      ) {
        return true;
      }
    }
  }
  return false;
}

export async function loadNotificationLookups(db: NotificationSqlClient): Promise<FeedLookups> {
  const identityById = new Map<string, IdentityLookup>();
  const identityByName = new Map<string, IdentityLookup>();
  const sessionByAgentId = new Map<string, string>();
  const threadNameById = new Map<string, string>();
  const threadIdByName = new Map<string, string>();

  const idRows = await db.execute("SELECT agent_id, name, active_session_id FROM identities_directory_v1");
  for (const row of idRows.rows) {
    const agentId = nonEmptyString(row.agent_id);
    if (!agentId) continue;
    const name = nonEmptyString(row.name);
    const entry: IdentityLookup = { agentId, name, node: null };
    identityById.set(agentId, entry);
    if (name && !identityByName.has(name)) {
      identityByName.set(name, entry);
    }
  }

  const remoteAgents = await loadRemoteAgentsSafe(db);
  for (const remote of remoteAgents) {
    const entry: IdentityLookup = {
      agentId: remote.agentId,
      name: remote.qualifiedName || remote.remoteName || null,
      node: remote.node || null,
    };
    if (!identityById.has(remote.agentId)) {
      identityById.set(remote.agentId, entry);
    } else {
      const existing = identityById.get(remote.agentId)!;
      if (!existing.node && entry.node) existing.node = entry.node;
    }
    if (remote.qualifiedName && !identityByName.has(remote.qualifiedName)) {
      identityByName.set(remote.qualifiedName, entry);
    }
    const remoteSession = nonEmptyString(remote.sessionId) ?? nonEmptyString(remote.runtimeId);
    if (remoteSession && !sessionByAgentId.has(remote.agentId)) {
      sessionByAgentId.set(remote.agentId, remoteSession);
    }
  }

  const rtRows = await db.execute(
    `SELECT r.agent_id, r.runtime_id,
            COALESCE(
              r.session_id,
              CASE WHEN lower(COALESCE(r.status, 'stopped')) NOT IN ('stopped', 'offline')
                   THEN d.active_session_id
                   ELSE NULL END
            ) AS session_id,
            r.status, r.updated_at
     FROM core_shared_runtime_status_v1 r
     LEFT JOIN identities_directory_v1 d ON d.agent_id = r.agent_id
     ORDER BY CASE WHEN lower(COALESCE(r.status, 'stopped')) IN ('stopped', 'offline') THEN 1 ELSE 0 END ASC,
       r.updated_at DESC`,
  );
  for (const row of rtRows.rows) {
    const agentId = nonEmptyString(row.agent_id);
    const sid = nonEmptyString(row.session_id) ?? nonEmptyString(row.runtime_id);
    if (agentId && sid && !sessionByAgentId.has(agentId)) {
      sessionByAgentId.set(agentId, sid);
    }
  }

  const threadRows = await db.execute("SELECT thread_id, name FROM core_shared_threads_v1");
  for (const row of threadRows.rows) {
    const threadId = nonEmptyString(row.thread_id);
    const name = nonEmptyString(row.name);
    if (threadId && name) {
      threadNameById.set(threadId, name);
      threadIdByName.set(name, threadId);
    }
  }

  return {
    identityById,
    identityByName,
    sessionByAgentId,
    threadNameById,
    threadIdByName,
  };
}

export function resolveNotificationTargetEnrichment(
  targetJson: unknown,
  lookups: FeedLookups,
  outcome?: {
    recipientAgentId: string | null;
    recipientSessionId: string | null;
    state: NotificationDeliveryState;
    error: string | null;
  },
): NotificationTargetEnrichment {
  const parsed = parseTargetRecord(targetJson);
  const rawKind = nonEmptyString(parsed?.kind);
  let agentId = nonEmptyString(parsed?.agentId)
    ?? (outcome?.recipientAgentId && !outcome.recipientAgentId.startsWith("session:")
      ? outcome.recipientAgentId
      : null);
  let threadId = nonEmptyString(parsed?.threadId);
  const rawThreadName = nonEmptyString(parsed?.thread);
  if (!threadId && rawThreadName) {
    threadId = lookups.threadIdByName.get(rawThreadName) ?? null;
  }
  const rawName = nonEmptyString(parsed?.name);
  if (!agentId && !threadId && rawName) {
    const idByName = lookups.identityByName.get(rawName);
    if (idByName) {
      agentId = idByName.agentId;
    } else {
      const tid = lookups.threadIdByName.get(rawName);
      if (tid) threadId = tid;
    }
  }
  const identity = agentId ? lookups.identityById.get(agentId) : undefined;
  const agentName = identity?.name ?? (agentId ? null : (threadId ? null : rawName));
  const node = identity?.node ?? null;
  const sessionId = nonEmptyString(parsed?.sessionId)
    ?? outcome?.recipientSessionId
    ?? (agentId ? lookups.sessionByAgentId.get(agentId) ?? null : null);

  let targetKind: NotificationTargetKind;
  if (threadId || rawKind === "thread") {
    targetKind = "thread";
  } else if (rawKind === "session" || (!agentId && sessionId)) {
    targetKind = "session";
  } else if (rawKind === "dm") {
    targetKind = "dm";
  } else {
    targetKind = "agent";
  }

  return {
    targetKind,
    ...(agentId ? { agentId } : {}),
    ...(agentName ? { agentName } : {}),
    ...(sessionId ? { sessionId } : {}),
    ...(threadId ? { threadId } : {}),
    ...(node ? { node } : {}),
    ...(outcome ? { deliveryState: outcome.state } : {}),
    ...(outcome?.error ? { deliveryError: outcome.error } : {}),
  };
}

export async function queryNotificationFeed(
  db: NotificationSqlClient,
  options: NotificationFeedQueryOptions = {},
): Promise<NotificationFeedResponse> {
  const limit = Math.max(
    1,
    Math.min(MAX_NOTIFICATION_FEED_LIMIT, Math.trunc(options.limit ?? DEFAULT_NOTIFICATION_FEED_LIMIT)),
  );
  const readerScope = options.readerScope ?? OPERATOR_READER_SCOPE;
  const deviceScope = options.deviceScope;

  if (
    deviceScope
    && deviceScope.allowedAgentIds.size === 0
    && deviceScope.allowedThreadIds.size === 0
  ) {
    return emptyFeedResponse();
  }

  const lookups = await loadNotificationLookups(db);
  const readMap = await loadNotificationReads(db, readerScope);
  const allItems = await collectAuthorizedFeedItems(db, lookups, readMap, deviceScope);

  // Counts reflect the caller's full authorized cross-session feed (independent of
  // pagination `before` or narrow filter tabs so badges remain accurate).
  const counts: NotificationFeedCounts = {
    unread: 0,
    needsAttention: 0,
    byKind: { notification: 0, delivery_failure: 0 },
  };
  for (const item of allItems) {
    counts.byKind[item.kind] += 1;
    if (!item.seen) counts.unread += 1;
    if (isItemNeedsAttention(item)) counts.needsAttention += 1;
  }

  const filtered = allItems.filter((item) => {
    if (options.before !== undefined && !(item.when < options.before)) return false;
    if (options.agentId && item.agentId !== options.agentId) return false;
    if (options.source && item.source !== options.source) return false;
    if (options.kind && item.kind !== options.kind) return false;
    if (options.needsAttention === true && !isItemNeedsAttention(item)) return false;
    if (options.needsAttention === false && isItemNeedsAttention(item)) return false;
    return true;
  });

  const hasMore = filtered.length > limit;
  const items = filtered.slice(0, limit);
  const nextBefore = hasMore && items.length > 0 ? items[items.length - 1]!.when : null;

  return { items, nextBefore, hasMore, counts };
}

export async function markNotificationsRead(
  db: NotificationSqlClient,
  rawIds: readonly string[],
  options: {
    deviceScope?: NotificationDeviceScope;
    readerScope?: string;
    now?: () => number;
  } = {},
): Promise<{ ok: true; readAt: number; markedIds: string[] } | { ok: false; status: number; code: string; message: string }> {
  const uniqueIds = [...new Set(rawIds.map((id) => id.trim()).filter((id) => id.length > 0))];
  if (uniqueIds.length === 0 || uniqueIds.length > MAX_NOTIFICATION_READ_IDS) {
    return {
      ok: false,
      status: 400,
      code: "bad_request",
      message: `ids must contain between 1 and ${MAX_NOTIFICATION_READ_IDS} non-empty identifiers`,
    };
  }

  const readerScope = options.readerScope ?? OPERATOR_READER_SCOPE;

  // Fail closed for paired devices: every requested ID must belong to an item in
  // the device's authorized agent/thread scope before any write occurs.
  if (options.deviceScope) {
    if (
      options.deviceScope.allowedAgentIds.size === 0
      && options.deviceScope.allowedThreadIds.size === 0
    ) {
      return {
        ok: false,
        status: 403,
        code: "forbidden",
        message: "device is not authorized to mark notifications read",
      };
    }
    const lookups = await loadNotificationLookups(db);
    const readMap = await loadNotificationReads(db, readerScope);
    const authorized = await collectAuthorizedFeedItems(db, lookups, readMap, options.deviceScope);
    const allowedIds = new Set(authorized.map((item) => item.id));
    for (const id of uniqueIds) {
      if (!allowedIds.has(id)) {
        return {
          ok: false,
          status: 403,
          code: "forbidden",
          message: "one or more notification ids are outside this device's authorized scope",
        };
      }
    }
  }

  await ensureNotificationReadsTableExists(db);
  const readAt = (options.now ?? Date.now)();
  const statements = uniqueIds.map((id) => ({
    sql: `INSERT INTO gateway_notification_reads (item_id, reader_scope, read_at)
          VALUES (?, ?, ?)
          ON CONFLICT(item_id, reader_scope) DO UPDATE SET
            read_at = CASE WHEN gateway_notification_reads.read_at > 0 THEN gateway_notification_reads.read_at ELSE excluded.read_at END`,
    args: [id, readerScope, readAt],
  }));
  if (typeof db.batch === "function") {
    await db.batch(statements, "write");
  } else {
    for (const stmt of statements) {
      await db.execute(stmt);
    }
  }
  return { ok: true, readAt, markedIds: uniqueIds };
}

export interface DeliveryOutcomeSummary {
  recipientAgentId: string | null;
  recipientSessionId: string | null;
  state: NotificationDeliveryState;
  error: string | null;
  sortRank: number;
  sortTs: number;
  sortKey: string;
}

const DELIVERY_LOOKUP_CHUNK = 200;

function deliveryStateRank(state: NotificationDeliveryState): number {
  if (state === "error") return 0;
  if (state === "unknown") return 1;
  return 2;
}

/**
 * Load the highest-priority delivery status per message_id from the authoritative
 * `core_shared_delivery_v1` view without SQLite-only `rowid` or correlated subqueries.
 */
export async function loadPrimaryDeliveryByMessageIds(
  db: NotificationSqlClient,
  messageIds: readonly string[],
): Promise<Map<string, DeliveryOutcomeSummary>> {
  const unique = [...new Set(messageIds.filter((id) => id.length > 0))];
  const byMessage = new Map<string, DeliveryOutcomeSummary>();
  if (unique.length === 0) return byMessage;

  for (let i = 0; i < unique.length; i += DELIVERY_LOOKUP_CHUNK) {
    const chunk = unique.slice(i, i + DELIVERY_LOOKUP_CHUNK);
    const placeholders = chunk.map(() => "?").join(", ");
    const res = await db.execute({
      sql: `SELECT message_id, recipient_agent_id, recipient_runtime_id, state, error_json, created_at, updated_at
            FROM core_shared_delivery_v1
            WHERE message_id IN (${placeholders})`,
      args: chunk,
    });
    for (const row of res.rows) {
      const messageId = nonEmptyString(row.message_id);
      if (!messageId) continue;
      const state = normalizeDeliveryState(row.state);
      const recipientAgentId = nonEmptyString(row.recipient_agent_id);
      const recipientSessionId = nonEmptyString(row.recipient_runtime_id);
      const error = extractShortDeliveryError(row.error_json);
      const sortRank = deliveryStateRank(state);
      const sortTs = Number(row.updated_at ?? row.created_at ?? 0);
      const sortKey = `${recipientAgentId ?? ""}:${recipientSessionId ?? ""}`;
      const summary: DeliveryOutcomeSummary = {
        recipientAgentId,
        recipientSessionId,
        state,
        error,
        sortRank,
        sortTs,
        sortKey,
      };
      const existing = byMessage.get(messageId);
      if (
        !existing
        || sortRank < existing.sortRank
        || (sortRank === existing.sortRank && sortTs > existing.sortTs)
        || (sortRank === existing.sortRank && sortTs === existing.sortTs && sortKey > existing.sortKey)
      ) {
        byMessage.set(messageId, summary);
      }
      if (recipientAgentId) {
        const pairKey = `${messageId}\0${recipientAgentId}`;
        const existingPair = byMessage.get(pairKey);
        if (
          !existingPair
          || sortRank < existingPair.sortRank
          || (sortRank === existingPair.sortRank && sortTs > existingPair.sortTs)
          || (sortRank === existingPair.sortRank && sortTs === existingPair.sortTs && sortKey > existingPair.sortKey)
        ) {
          byMessage.set(pairKey, summary);
        }
      }
    }
  }
  return byMessage;
}

async function collectAuthorizedFeedItems(
  db: NotificationSqlClient,
  lookups: FeedLookups,
  readMap: Map<string, number>,
  deviceScope?: NotificationDeviceScope,
): Promise<NotificationFeedItem[]> {
  const notifRows = await db.execute({
    sql: `SELECT n.notification_id, n.message_id, n.source, n.target_json, n.summary, n.body, n.created_at
          FROM gateway_notifications n
          ORDER BY n.created_at DESC, n.notification_id DESC
          LIMIT ?`,
    args: [MAX_SOURCE_SCAN_ROWS],
  });

  const notifMessageIds = new Set<string>();
  const messageIdList: string[] = [];
  for (const row of notifRows.rows) {
    const messageId = nonEmptyString(row.message_id);
    if (messageId) {
      notifMessageIds.add(messageId);
      messageIdList.push(messageId);
    }
  }
  const deliveryByMessage = await loadPrimaryDeliveryByMessageIds(db, messageIdList);

  const items: NotificationFeedItem[] = [];

  for (const row of notifRows.rows) {
    const id = String(row.notification_id);
    const messageId = nonEmptyString(row.message_id);
    const targetRaw = parseJsonSafe(row.target_json);
    const routedTo = extractRoutedTokens(targetRaw);
    const targetObj =
      targetRaw && typeof targetRaw === "object" && !Array.isArray(targetRaw)
        ? (targetRaw as Record<string, unknown>)
        : null;
    const explicitTargetAgentId = nonEmptyString(targetObj?.agentId)
      ?? (nonEmptyString(targetObj?.name)
        ? lookups.identityByName.get(nonEmptyString(targetObj?.name)!)?.agentId ?? null
        : null);
    const matchedDelivery = messageId
      ? ((explicitTargetAgentId
          ? deliveryByMessage.get(`${messageId}\0${explicitTargetAgentId}`)
          : undefined) ?? deliveryByMessage.get(messageId))
      : undefined;
    const outcome = matchedDelivery
      ? {
        recipientAgentId: matchedDelivery.recipientAgentId,
        recipientSessionId: matchedDelivery.recipientSessionId,
        state: matchedDelivery.state,
        error: matchedDelivery.error,
      }
      : undefined;
    const enriched = resolveNotificationTargetEnrichment(targetRaw, lookups, outcome);

    if (
      deviceScope
      && !matchesDeviceNotificationScope(
        { agentId: enriched.agentId ?? null, threadId: enriched.threadId ?? null, routedTo },
        deviceScope,
      )
    ) {
      continue;
    }

    const readAt = readMap.get(id) ?? null;
    const state: NotificationDeliveryState = enriched.deliveryState ?? "delivered";
    items.push({
      id,
      kind: "notification",
      source: nonEmptyString(row.source),
      topic: extractTopic(targetRaw),
      summary: nonEmptyString(row.summary),
      body: boundText(String(row.body ?? ""), MAX_NOTIFICATION_BODY_CHARS),
      when: Number(row.created_at ?? 0),
      targetKind: enriched.targetKind,
      agentId: enriched.agentId ?? null,
      agentName: enriched.agentName ?? null,
      sessionId: enriched.sessionId ?? null,
      threadId: enriched.threadId ?? null,
      node: enriched.node ?? null,
      deliveryState: state,
      deliveryError: enriched.deliveryError ?? null,
      retryable: Boolean(messageId) && (state === "error" || state === "unknown"),
      messageId,
      readAt,
      seen: readAt !== null,
    });
  }

  const failureRows = await db.execute({
    sql: `SELECT d.message_id, d.recipient_agent_id, d.recipient_runtime_id AS recipient_session_id,
                 d.state, d.error_json, d.created_at AS attempted_at, d.updated_at AS settled_at,
                 m.kind AS msg_kind, m.from_name, m.to_name, m.to_agent_id, m.thread_id, m.topic,
                 m.summary, m.body, m.created_at
          FROM core_shared_delivery_v1 d
          LEFT JOIN core_shared_thread_messages_v1 m ON m.message_id = d.message_id
          WHERE d.state IN ('error', 'unknown', 'failed')
            AND NOT EXISTS (SELECT 1 FROM gateway_notifications n WHERE n.message_id = d.message_id)
          ORDER BY COALESCE(d.updated_at, d.created_at, m.created_at, 0) DESC,
                   d.message_id DESC
          LIMIT ?`,
    args: [MAX_SOURCE_SCAN_ROWS],
  });

  const localByMessageId = new Map<string, LocalMessageIpcRow>();
  const missingMessageIds = [...new Set(
    failureRows.rows
      .filter((row) => !nonEmptyString(row.msg_kind))
      .map((row) => nonEmptyString(row.message_id))
      .filter((id): id is string => id !== null && !notifMessageIds.has(id)),
  )];
  if (missingMessageIds.length > 0) {
    // Non-thread messages (DMs, topics) are outside `core_shared_thread_messages_v1`.
    // `local.messages.page` only accepts a single `messageId`, so bound in-flight IPC calls
    // and swallow unavailability so the feed still returns the delivery failure row.
    const concurrency = Math.min(8, missingMessageIds.length);
    let nextIndex = 0;
    await Promise.all(
      Array.from({ length: concurrency }, async () => {
        while (nextIndex < missingMessageIds.length) {
          const mid = missingMessageIds[nextIndex++]!;
          try {
            const rows = await queryLocalMessagesPage(db as Client, { messageId: mid, limit: 1 });
            if (rows[0]) localByMessageId.set(mid, rows[0]);
          } catch {
            // Leave missing metadata empty when daemon IPC is unavailable.
          }
        }
      }),
    );
  }

  for (const row of failureRows.rows) {
    const messageId = nonEmptyString(row.message_id);
    if (!messageId || notifMessageIds.has(messageId)) continue;
    const localMsg = localByMessageId.get(messageId);
    const rawRecipientAgent = nonEmptyString(row.recipient_agent_id);
    const recipientSessionId = nonEmptyString(row.recipient_session_id);
    const id = deliveryFailureItemId(messageId, rawRecipientAgent, recipientSessionId);

    const agentId = (rawRecipientAgent && !rawRecipientAgent.startsWith("session:")
      ? rawRecipientAgent
      : null)
      ?? nonEmptyString(row.to_agent_id)
      ?? nonEmptyString(localMsg?.toAgentId);
    const threadId = nonEmptyString(row.thread_id) ?? nonEmptyString(localMsg?.threadId);
    const identity = agentId ? lookups.identityById.get(agentId) : undefined;
    const agentName = identity?.name ?? nonEmptyString(row.to_name) ?? nonEmptyString(localMsg?.toName);
    const node = identity?.node ?? null;
    const sessionId = (agentId ? lookups.sessionByAgentId.get(agentId) ?? null : null)
      ?? recipientSessionId;

    const routedTo: string[] = [];
    if (agentId) routedTo.push(agentId);
    if (agentName) routedTo.push(agentName);
    if (threadId) {
      routedTo.push(threadId);
      const tname = lookups.threadNameById.get(threadId);
      if (tname) routedTo.push(tname);
    }

    if (
      deviceScope
      && !matchesDeviceNotificationScope({ agentId, threadId, routedTo }, deviceScope)
    ) {
      continue;
    }

    const msgKind = nonEmptyString(row.msg_kind) ?? nonEmptyString(localMsg?.kind);
    const targetKind: NotificationTargetKind = threadId || msgKind === "thread"
      ? "thread"
      : msgKind === "dm"
        ? "dm"
        : sessionId && !agentId
          ? "session"
          : "agent";
    const state = normalizeDeliveryState(row.state);
    const deliveryError = extractShortDeliveryError(row.error_json);
    const when = Number(row.settled_at ?? row.attempted_at ?? row.created_at ?? localMsg?.createdAt ?? 0);
    const summary = nonEmptyString(row.summary)
      ?? nonEmptyString(localMsg?.summary)
      ?? (agentName ? `Delivery failed to ${agentName}` : "Delivery failed");
    const readAt = readMap.get(id) ?? null;

    items.push({
      id,
      kind: "delivery_failure",
      source: nonEmptyString(row.from_name) ?? nonEmptyString(localMsg?.fromName) ?? "nexus",
      topic: nonEmptyString(row.topic) ?? nonEmptyString(localMsg?.topic),
      summary,
      body: boundText(String(row.body ?? localMsg?.body ?? ""), MAX_NOTIFICATION_BODY_CHARS),
      when,
      targetKind,
      agentId,
      agentName,
      sessionId,
      threadId,
      node,
      deliveryState: state,
      deliveryError,
      retryable: true,
      messageId,
      readAt,
      seen: readAt !== null,
    });
  }

  items.sort((a, b) => b.when - a.when || b.id.localeCompare(a.id));
  return items;
}

async function loadNotificationReads(
  db: NotificationSqlClient,
  readerScope: string,
): Promise<Map<string, number>> {
  const map = new Map<string, number>();
  let rows;
  try {
    rows = await db.execute({
      sql: "SELECT item_id, read_at FROM gateway_notification_reads WHERE reader_scope = ?",
      args: [readerScope],
    });
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    if (/no such table/i.test(message)) return map;
    throw err;
  }
  for (const row of rows.rows) {
    const id = nonEmptyString(row.item_id);
    const readAt = Number(row.read_at);
    if (id && Number.isFinite(readAt) && readAt > 0) {
      map.set(id, readAt);
    }
  }
  return map;
}

async function ensureNotificationReadsTableExists(db: NotificationSqlClient): Promise<void> {
  await db.execute(
    `CREATE TABLE IF NOT EXISTS gateway_notification_reads (
      item_id TEXT NOT NULL,
      reader_scope TEXT NOT NULL,
      read_at BIGINT NOT NULL,
      PRIMARY KEY (item_id, reader_scope)
    )`,
  );
}

async function loadRemoteAgentsSafe(db: NotificationSqlClient): Promise<ProjectedRemoteAgentRow[]> {
  try {
    return await listProjectedRemoteAgents(db as Client);
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    if (/no such table/i.test(message)) return [];
    throw err;
  }
}

function emptyFeedResponse(): NotificationFeedResponse {
  return {
    items: [],
    nextBefore: null,
    hasMore: false,
    counts: {
      unread: 0,
      needsAttention: 0,
      byKind: { notification: 0, delivery_failure: 0 },
    },
  };
}

function isItemNeedsAttention(item: NotificationFeedItem): boolean {
  return !item.seen || item.deliveryState === "error" || item.deliveryState === "unknown";
}

function normalizeDeliveryState(raw: unknown): NotificationDeliveryState {
  const value = typeof raw === "string" ? raw.trim().toLowerCase() : "";
  if (value === "failed") return "error";
  if (value === "delivered" || value === "error" || value === "unknown" || value === "pending") {
    return value;
  }
  return "delivered";
}

export function extractShortDeliveryError(raw: unknown): string | null {
  if (raw === null || raw === undefined) return null;
  const text = String(raw).trim();
  if (!text) return null;
  const sanitize = (value: string): string | null => {
    const clean = value.replace(/[\u0000-\u001f\u007f]+/g, " ").replace(/\s+/g, " ").trim();
    return clean ? boundText(clean, MAX_NOTIFICATION_ERROR_CHARS) : null;
  };
  const parsed = parseJsonSafe(text);
  if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
    const rec = parsed as Record<string, unknown>;
    const candidate = nonEmptyString(rec.message)
      ?? nonEmptyString(rec.error)
      ?? nonEmptyString(rec.reason)
      ?? nonEmptyString(rec.code);
    if (candidate) return sanitize(candidate);
    return null;
  }
  return sanitize(text);
}

function parseJsonSafe(raw: unknown): unknown {
  if (typeof raw !== "string") return raw;
  const trimmed = raw.trim();
  if (!trimmed) return null;
  try {
    return JSON.parse(trimmed) as unknown;
  } catch (err) {
    void err;
    return null;
  }
}

function parseTargetRecord(target: unknown): Record<string, unknown> | null {
  const val = parseJsonSafe(target);
  if (!val || typeof val !== "object" || Array.isArray(val)) return null;
  return val as Record<string, unknown>;
}

function extractTopic(target: unknown): string | null {
  const rec = parseTargetRecord(target);
  return nonEmptyString(rec?.topic);
}

function extractRoutedTokens(target: unknown): string[] {
  if (typeof target === "string") return target.trim() ? [target.trim()] : [];
  if (Array.isArray(target)) return target.flatMap(extractRoutedTokens);
  const rec = parseTargetRecord(target);
  if (!rec) return [];
  return [rec.agentId, rec.threadId, rec.name, rec.thread, rec.topic, rec.group]
    .filter((value): value is string => typeof value === "string" && value.trim().length > 0)
    .map((value) => value.trim());
}

function nonEmptyString(value: unknown): string | null {
  if (typeof value !== "string") return null;
  const trimmed = value.trim();
  return trimmed.length > 0 ? trimmed : null;
}

function boundText(text: string, maxChars: number): string {
  if (text.length <= maxChars) return text;
  return `${text.slice(0, Math.max(0, maxChars - 1))}…`;
}
