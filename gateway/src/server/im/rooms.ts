import type { Client, Row } from "@libsql/client";

import { requiredText, type SqlExecutor } from "./db";

export type ImRoomDirection = "both" | "in" | "out";

/** An operator-owned room <-> Nexus thread mapping, shared by every account in the room. */
export interface ImRoomMapping {
  provider: string;
  workspace: string;
  roomId: string;
  threadName: string;
  direction: ImRoomDirection;
  createdBy: string;
  createdAt: number;
}

export class ImRoomConflictError extends Error {
  readonly code = "im_room_conflict";
  constructor(readonly current: ImRoomMapping) {
    super(`${current.provider}/${current.roomId} is already mapped to thread ${current.threadName}`);
    this.name = "ImRoomConflictError";
  }
}

/**
 * Map a room to a thread. The mapping is the grant (members of a mapped room reach the thread).
 * It also writes the shared ('' account) thread lane binding the outbox routes by, in one batch.
 */
/** The chat already routes to another lane (e.g. a binding kept from before the IM core). */
export class ImRoomBindingConflictError extends Error {
  readonly code = "im_room_binding_conflict";
  constructor(readonly provider: string, readonly roomId: string, readonly laneKind: string, readonly laneName: string) {
    super(`${provider}/${roomId} already routes to ${laneKind} ${laneName}; unbind it before mapping the room`);
    this.name = "ImRoomBindingConflictError";
  }
}

export async function mapImRoom(
  db: Client,
  input: Omit<ImRoomMapping, "createdAt" | "workspace" | "direction"> & {
    workspace?: string;
    direction?: ImRoomDirection;
  },
  now = Date.now(),
): Promise<ImRoomMapping> {
  const provider = requiredText(input.provider, "provider");
  const roomId = requiredText(input.roomId, "roomId");
  const threadName = requiredText(input.threadName, "threadName");
  const direction = input.direction ?? "both";
  if (!["both", "in", "out"].includes(direction)) throw new Error(`unsupported room direction ${direction}`);
  const existing = await getImRoom(db, provider, roomId);
  if (existing && existing.threadName !== threadName) throw new ImRoomConflictError(existing);
  const current = await sharedBinding(db, provider, roomId);
  if (current && (current.laneKind !== "thread" || current.laneName !== threadName)) {
    throw new ImRoomBindingConflictError(provider, roomId, current.laneKind, current.laneName);
  }
  // Atomic portable write batch: re-verifies inside the same batch that the shared binding
  // belongs to this exact thread; if a concurrent writer/legacy binding won, violating the
  // existing `direction` CHECK aborts and rolls back both tables with zero TEMP tables.
  await db.batch([
    {
      sql: `INSERT INTO gateway_im_rooms (provider, workspace, room_id, thread_name, direction, created_by, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(provider, room_id) DO UPDATE SET direction = excluded.direction`,
      args: [provider, input.workspace?.trim() ?? "", roomId, threadName, direction,
        requiredText(input.createdBy, "createdBy"), now],
    },
    {
      sql: `INSERT OR IGNORE INTO gateway_transport_lane_bindings
              (provider, external_chat_id, lane_kind, lane_name, created_at, account_id)
            VALUES (?, ?, 'thread', ?, ?, '')`,
      args: [provider, roomId, threadName, now],
    },
    {
      sql: `UPDATE gateway_im_rooms
            SET direction = CASE
              WHEN (
                SELECT COUNT(*) FROM gateway_transport_lane_bindings
                WHERE provider = ? AND external_chat_id = ? AND account_id = ''
                  AND lane_kind = 'thread' AND lane_name = ?
              ) = 1 THEN direction
              ELSE '__im_room_binding_conflict__'
            END
            WHERE provider = ? AND room_id = ?`,
      args: [provider, roomId, threadName, provider, roomId],
    },
  ], "write");
  return (await getImRoom(db, provider, roomId))!;
}

export async function unmapImRoom(db: Client, provider: string, roomId: string): Promise<boolean> {
  const existing = await getImRoom(db, provider, roomId);
  if (!existing) return false;
  await db.batch([
    { sql: "DELETE FROM gateway_im_rooms WHERE provider = ? AND room_id = ?", args: [provider, roomId] },
    {
      sql: `DELETE FROM gateway_transport_lane_bindings
            WHERE provider = ? AND external_chat_id = ? AND account_id = ''
              AND lane_kind = 'thread' AND lane_name = ?`,
      args: [provider, roomId, existing.threadName],
    },
  ], "write");
  return true;
}

export async function getImRoom(
  db: SqlExecutor,
  provider: string,
  roomId: string,
): Promise<ImRoomMapping | undefined> {
  const rows = await db.execute({
    sql: "SELECT * FROM gateway_im_rooms WHERE provider = ? AND room_id = ? LIMIT 1",
    args: [provider, roomId],
  });
  return rows.rows[0] ? mapRoom(rows.rows[0]) : undefined;
}

export async function listImRooms(db: SqlExecutor, provider?: string): Promise<ImRoomMapping[]> {
  const rows = provider
    ? await db.execute({ sql: "SELECT * FROM gateway_im_rooms WHERE provider = ? ORDER BY room_id", args: [provider] })
    : await db.execute("SELECT * FROM gateway_im_rooms ORDER BY provider, room_id");
  return rows.rows.map(mapRoom);
}

export interface ChatLaneBinding {
  provider: string;
  externalChatId: string;
  laneKind: "thread" | "dm";
  laneName: string;
  /** '' for shared rooms and legacy rows; set for per-account DMs. */
  accountId: string;
}

/** Every lane row for one chat (one per account at most, by the v13 key). */
export async function bindingsForChat(
  db: SqlExecutor,
  provider: string,
  externalChatId: string,
): Promise<ChatLaneBinding[]> {
  const rows = await db.execute({
    sql: `SELECT provider, external_chat_id, lane_kind, lane_name, account_id
          FROM gateway_transport_lane_bindings
          WHERE provider = ? AND external_chat_id = ?
          ORDER BY account_id`,
    args: [provider, externalChatId],
  });
  return rows.rows.map(mapBinding);
}

/** Bind an allowed DM chat to the person's principal lane for exactly one account. */
export async function bindAccountDmLane(
  db: SqlExecutor,
  input: { provider: string; externalChatId: string; principalId: string; accountId: string },
  now = Date.now(),
): Promise<ChatLaneBinding> {
  await db.execute({
    sql: `INSERT OR IGNORE INTO gateway_transport_lane_bindings
            (provider, external_chat_id, lane_kind, lane_name, created_at, account_id)
          VALUES (?, ?, 'dm', ?, ?, ?)`,
    args: [input.provider, input.externalChatId, input.principalId, now, input.accountId],
  });
  const bound = (await bindingsForChat(db, input.provider, input.externalChatId))
    .find((row) => row.accountId === input.accountId);
  if (!bound || bound.laneKind !== "dm" || bound.laneName !== input.principalId) {
    throw new Error(`${input.provider}/${input.externalChatId} is bound to a different lane`);
  }
  return bound;
}

async function sharedBinding(db: SqlExecutor, provider: string, chatId: string) {
  return (await bindingsForChat(db, provider, chatId)).find((row) => row.accountId === "");
}

function mapRoom(row: Row): ImRoomMapping {
  return {
    provider: String(row.provider),
    workspace: String(row.workspace ?? ""),
    roomId: String(row.room_id),
    threadName: String(row.thread_name),
    direction: String(row.direction) as ImRoomDirection,
    createdBy: String(row.created_by),
    createdAt: Number(row.created_at),
  };
}

function mapBinding(row: Row): ChatLaneBinding {
  const laneKind = String(row.lane_kind);
  if (laneKind !== "thread" && laneKind !== "dm") throw new Error(`invalid stored lane kind ${laneKind}`);
  return {
    provider: String(row.provider),
    externalChatId: String(row.external_chat_id),
    laneKind,
    laneName: String(row.lane_name),
    accountId: String(row.account_id ?? ""),
  };
}
