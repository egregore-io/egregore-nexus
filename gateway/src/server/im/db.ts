import type { Client, Transaction } from "@libsql/client";
import { emitGatewayLog } from "../logging/nexusLogsDb";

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
  _db: SqlExecutor,
  level: "debug" | "info" | "warn",
  code: string,
  data: Record<string, string | number | boolean | undefined>,
  _now = Date.now(),
): Promise<void> {
  const conversation = typeof data.provider === "string" && typeof data.chatId === "string"
    ? `${data.provider}:${data.chatId}`
    : null;
  emitGatewayLog({
    level,
    component: "gateway",
    event: "gateway.im.event",
    summary: `${code}${conversation ? ` (${conversation})` : ""}`,
    client_message_id: typeof data.messageId === "string" ? data.messageId : undefined,
    data: { code, ...data },
  });
}
