// Own the local libSQL connection on this thread. Its execute/commit calls can
// synchronously wait on the filesystem even though their JS API returns promises.
import { parentPort, workerData } from "node:worker_threads";
import { createClient, LibsqlBatchError, LibsqlError } from "@libsql/client";

const db = createClient(workerData);
const TRANSACTION_GUARD_SAVEPOINT = "_gw_tx_guard";
const TRANSACTION_END_SQL_RE = /\b(?:rollback|commit|end)\b/i;
let inActiveTransaction = false;
let poisoned;
let tail = Promise.resolve();

function beginSqlForMode(mode = "write") {
  if (mode === "write") return "BEGIN IMMEDIATE";
  if (mode === "read") return "BEGIN TRANSACTION READONLY";
  if (mode === "deferred") return "BEGIN DEFERRED";
  throw new RangeError(
    'Unknown transaction mode, supported values are "write", "read" and "deferred"',
  );
}

function isNoActiveTransactionError(error) {
  const message = error instanceof Error ? error.message : String(error ?? "");
  return /no transaction is active/i.test(message);
}

function isClientClosedError(error) {
  if (error && typeof error === "object" && error.code === "CLIENT_CLOSED") return true;
  const message = error instanceof Error ? error.message : String(error ?? "");
  return /client is closed/i.test(message);
}

function poisonWorker(cause) {
  if (!poisoned) {
    poisoned = new LibsqlError(
      "Gateway store worker connection retired after unproved transaction cleanup",
      "CLIENT_CLOSED",
      undefined,
      undefined,
      cause instanceof Error ? cause : undefined,
    );
  }
  inActiveTransaction = false;
  try {
    db.close();
  } catch {
    // Best-effort close; `poisoned` permanently fences this worker handle.
  }
}

async function rollbackActiveTransaction({ rethrow = false } = {}) {
  if (!inActiveTransaction || db.closed) {
    inActiveTransaction = false;
    return;
  }
  try {
    await db.execute("ROLLBACK");
  } catch (error) {
    if (!isNoActiveTransactionError(error) && !isClientClosedError(error)) {
      poisonWorker(error);
      if (rethrow) throw error;
    }
  } finally {
    inActiveTransaction = false;
  }
}

async function verifyEngineTransactionAlive() {
  if (!inActiveTransaction) return;
  try {
    await db.execute(`RELEASE SAVEPOINT ${TRANSACTION_GUARD_SAVEPOINT}`);
    await db.execute(`SAVEPOINT ${TRANSACTION_GUARD_SAVEPOINT}`);
  } catch {
    await rollbackActiveTransaction();
  }
}

function resultSet(result) {
  // Numeric row properties and length are non-enumerable in libSQL.
  return { columns: result.columns, columnTypes: result.columnTypes,
    rows: result.rows.map(row => Array.from(row)), rowsAffected: result.rowsAffected,
    lastInsertRowid: result.lastInsertRowid };
}

async function run({ operation, args, inTransaction }) {
  if (poisoned && operation !== "close" && operation !== "reconnect") {
    throw poisoned;
  }
  if (inTransaction && !inActiveTransaction && operation !== "closeTransaction") {
    throw new LibsqlError("The transaction is closed", "TRANSACTION_CLOSED");
  }
  switch (operation) {
    case "begin": {
      const sql = beginSqlForMode(args[0]);
      await db.execute(sql);
      inActiveTransaction = true;
      try {
        await db.execute(`SAVEPOINT ${TRANSACTION_GUARD_SAVEPOINT}`);
      } catch (error) {
        await rollbackActiveTransaction();
        throw error;
      }
      return;
    }
    case "execute": {
      if (!inTransaction) return resultSet(await db.execute(...args));
      try {
        const result = resultSet(await db.execute(...args));
        const sql = typeof args[0] === "string" ? args[0] : args[0]?.sql ?? "";
        if (TRANSACTION_END_SQL_RE.test(sql)) {
          await verifyEngineTransactionAlive();
        }
        return result;
      } catch (error) {
        await verifyEngineTransactionAlive();
        throw error;
      }
    }
    case "batch": {
      if (!inTransaction) return (await db.batch(...args)).map(resultSet);
      const stmts = args[0] ?? [];
      const results = [];
      for (let i = 0; i < stmts.length; i += 1) {
        try {
          if (!inActiveTransaction) {
            throw new LibsqlError("The transaction is closed", "TRANSACTION_CLOSED");
          }
          const raw = stmts[i];
          const normalized = Array.isArray(raw) ? { sql: raw[0], args: raw[1] ?? [] } : raw;
          const result = resultSet(await db.execute(normalized));
          const sql = typeof normalized === "string" ? normalized : normalized.sql ?? "";
          if (TRANSACTION_END_SQL_RE.test(sql)) {
            await verifyEngineTransactionAlive();
          }
          results.push(result);
        } catch (error) {
          await verifyEngineTransactionAlive();
          if (error instanceof LibsqlBatchError) throw error;
          if (error instanceof LibsqlError) {
            throw new LibsqlBatchError(
              error.message,
              i,
              error.code,
              error.extendedCode,
              error.rawCode,
              error.cause instanceof Error ? error.cause : undefined,
            );
          }
          throw error;
        }
      }
      return results;
    }
    case "migrate": return (await db.migrate(...args)).map(resultSet);
    case "executeMultiple": {
      if (inTransaction) {
        throw new LibsqlError(
          "executeMultiple is not supported inside a serialized Gateway transaction",
          "SQLITE_MISUSE",
        );
      }
      return db.executeMultiple(...args);
    }
    case "commit": {
      try {
        await db.execute("COMMIT");
      } catch (error) {
        await rollbackActiveTransaction();
        throw error;
      } finally {
        inActiveTransaction = false;
      }
      return;
    }
    case "rollback":
      await rollbackActiveTransaction({ rethrow: true });
      return;
    case "closeTransaction":
      await rollbackActiveTransaction();
      return;
    case "sync": return db.sync();
    case "reconnect":
      inActiveTransaction = false;
      db.reconnect();
      poisoned = undefined;
      return;
    case "close":
      inActiveTransaction = false;
      db.close();
      return;
    default: throw new Error("unknown Gateway store operation");
  }
}

parentPort.on("message", message => {
  // Preserve ordering even for synchronous Client.close()/Transaction.close().
  tail = tail.then(async () => {
    let value, error;
    try { value = await run(message); }
    catch (cause) {
      error = { name: cause.name, message: cause.message, code: cause.code, rawCode: cause.rawCode,
        extendedCode: cause.extendedCode, cause: cause.cause };
    }
    const transactionClosed = !inActiveTransaction;
    parentPort.postMessage({ id: message.id, value, error, transactionClosed });
    if (message.operation === "close") parentPort.close();
  });
});
