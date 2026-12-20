/**
 * Portable, race-free, sweep-safe monotonic `BIGINT` sequence allocator backed by
 * `gateway_id_sequences` (`retention: "keep"`).
 *
 * Uses compare-and-swap (`UPDATE ... WHERE name = ? AND next_id = ?`) so it works identically
 * over both `@libsql/client` and `createPluginDbClientAdapter` (`plugin.db.query` +
 * `plugin.db.execute`, without relying on `AUTOINCREMENT`, `RETURNING`, `lastInsertRowid`, or
 * `MAX(id)+1` which races and reuses IDs after 14d sweeps).
 */
import type { Client } from "@libsql/client";

const SAFE_SEQUENCE_NAME_RE = /^[a-z][a-z0-9_]{0,127}$/;
const MAX_CAS_ATTEMPTS = 128;

export async function allocateDurableSequenceId(
  db: Pick<Client, "execute">,
  sequenceName: string,
): Promise<number> {
  if (!SAFE_SEQUENCE_NAME_RE.test(sequenceName)) {
    throw new Error(`invalid durable sequence name: '${sequenceName}'`);
  }
  await db.execute({
    sql: `INSERT INTO gateway_id_sequences (name, next_id)
          VALUES (?, 0)
          ON CONFLICT(name) DO NOTHING`,
    args: [sequenceName],
  });
  for (let attempt = 0; attempt < MAX_CAS_ATTEMPTS; attempt += 1) {
    const row = await db.execute({
      sql: "SELECT next_id FROM gateway_id_sequences WHERE name = ? LIMIT 1",
      args: [sequenceName],
    });
    const current = Number(row.rows[0]?.next_id ?? 0);
    if (!Number.isSafeInteger(current) || current < 0) {
      throw new Error(`corrupted durable sequence '${sequenceName}': ${String(row.rows[0]?.next_id)}`);
    }
    const next = current + 1;
    const claimed = await db.execute({
      sql: `UPDATE gateway_id_sequences
            SET next_id = ?
            WHERE name = ? AND next_id = ?`,
      args: [next, sequenceName, current],
    });
    if (claimed.rowsAffected === 1) {
      return next;
    }
  }
  throw new Error(`exhausted CAS attempts allocating durable sequence '${sequenceName}'`);
}
