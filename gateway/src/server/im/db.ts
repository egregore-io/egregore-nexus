import type { Client, Transaction } from "@libsql/client";

/** Anything that can run one statement: a client or an open transaction. */
export type SqlExecutor = Pick<Client, "execute"> | Pick<Transaction, "execute">;

export function requiredText(value: unknown, field: string): string {
  if (typeof value !== "string" || !value.trim()) throw new Error(`${field} is required`);
  return value.trim();
}

export function optionalText(value: unknown): string | undefined {
  return value === null || value === undefined ? undefined : String(value);
}

/**
 * Structured IM log row. `data` carries ids and codes only: never message text, credentials or
 * IM display names, so a log export cannot leak conversation content.
 */
export async function logImEvent(
  db: SqlExecutor,
  level: "debug" | "info" | "warn",
  code: string,
  data: Record<string, string | number | boolean | undefined>,
  now = Date.now(),
): Promise<void> {
  const conversation = typeof data.provider === "string" && typeof data.chatId === "string"
    ? `${data.provider}:${data.chatId}`
    : null;
  await db.execute({
    sql: `INSERT INTO logs (ts, level, scope, conversation_id, message, data)
          VALUES (?, ?, 'im', ?, ?, ?)`,
    args: [now, level, conversation, code, JSON.stringify({ code, ...data })],
  });
}
