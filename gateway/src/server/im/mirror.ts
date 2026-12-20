import { listImAccounts, type ImAccount } from "./accounts";
import type { SqlExecutor } from "./db";

/**
 * Thread mirroring (Owner's Slack decision, design 8): an enabled relay account with
 * `config.mirrorThreads` (true, or a list of thread names) gives every such Nexus thread its
 * own IM room, created on first post through the adapter's `ensureRoom`.
 */
export function accountMirrorsThread(account: Pick<ImAccount, "config">, threadName: string): boolean {
  const mirror = account.config.mirrorThreads;
  if (mirror === true) return true;
  return Array.isArray(mirror) && mirror.some((name) => name === threadName);
}

/** One mirroring relay account per provider that has no binding for this thread yet. */
export async function mirrorAccountsForThread(
  db: SqlExecutor,
  threadName: string,
  boundProviders: ReadonlySet<string>,
): Promise<ImAccount[]> {
  const chosen = new Map<string, ImAccount>();
  for (const account of await listImAccounts(db)) {
    if (!account.enabled || account.mode !== "relay") continue;
    if (boundProviders.has(account.provider) || chosen.has(account.provider)) continue;
    if (accountMirrorsThread(account, threadName)) chosen.set(account.provider, account);
  }
  return [...chosen.values()];
}

/** Point every room-pending row of this thread and account at the room the adapter ensured. */
export async function assignPendingRoom(
  db: SqlExecutor,
  input: { provider: string; accountId: string; threadName: string; roomId: string },
): Promise<number> {
  const result = await db.execute({
    sql: `UPDATE gateway_transport_outbox SET external_chat_id = ?
          WHERE provider = ? AND account_id = ? AND lane_kind = 'thread' AND lane_name = ?
            AND external_chat_id = '' AND state = 'pending'`,
    args: [input.roomId, input.provider, input.accountId, input.threadName],
  });
  return result.rowsAffected;
}

/** The room already mapped to this thread on this provider, if any. */
export async function roomIdForThread(
  db: SqlExecutor,
  provider: string,
  threadName: string,
): Promise<string | undefined> {
  const rows = await db.execute({
    sql: `SELECT room_id FROM gateway_im_rooms WHERE provider = ? AND thread_name = ?
          ORDER BY created_at, room_id LIMIT 1`,
    args: [provider, threadName],
  });
  return rows.rows[0]?.room_id ? String(rows.rows[0].room_id) : undefined;
}

/** Settle room-pending rows that can never get a room (e.g. the channel maps to another thread). */
export async function rejectPendingRoomRows(
  db: SqlExecutor,
  input: { provider: string; accountId: string; threadName: string },
  now = Date.now(),
): Promise<number> {
  const result = await db.execute({
    sql: `UPDATE gateway_transport_outbox SET state = 'rejected', settled_at = ?
          WHERE provider = ? AND account_id = ? AND lane_kind = 'thread' AND lane_name = ?
            AND external_chat_id = '' AND state = 'pending'`,
    args: [now, input.provider, input.accountId, input.threadName],
  });
  return result.rowsAffected;
}
