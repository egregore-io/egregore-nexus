import type { SqlExecutor } from "./db";

/** Inbound dedupe keys are kept 7 days (design 2.5); IM redelivery happens well inside that. */
export const TRANSPORT_INGRESS_WINDOW_MS = 7 * 24 * 60 * 60 * 1000;

export async function pruneTransportIngress(
  db: SqlExecutor,
  now = Date.now(),
  windowMs = TRANSPORT_INGRESS_WINDOW_MS,
): Promise<number> {
  const result = await db.execute({
    sql: "DELETE FROM gateway_transport_ingress WHERE received_at < ?",
    args: [now - windowMs],
  });
  return result.rowsAffected;
}
