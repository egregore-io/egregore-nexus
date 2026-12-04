import type { Client, InArgs, InStatement, Replicated, ResultSet, Row, Transaction, TransactionMode, Value } from "@libsql/client";
import { createRequire } from "node:module";
import { types } from "node:util";
import { Worker } from "node:worker_threads";
import type { GatewayStoreConfig } from "./config";

interface WireResult {
  columns: string[];
  columnTypes: string[];
  rows: Value[][];
  rowsAffected: number;
  lastInsertRowid: bigint | undefined;
}

function restoreResult(raw: WireResult): ResultSet {
  const rows = raw.rows.map(values => {
    const row = Object.defineProperty({}, "length", { value: values.length }) as Row;
    for (const [index, value] of values.entries()) {
      Object.defineProperty(row, index, { value });
      const name = raw.columns[index]!;
      if (!Object.hasOwn(row, name)) {
        Object.defineProperty(row, name, { value, enumerable: true, writable: true, configurable: true });
      }
    }
    return row;
  });
  return { ...raw, rows, toJSON() {
    return { ...raw, lastInsertRowid: raw.lastInsertRowid?.toString() ?? null,
      rows: rows.map(row => Array.from(row, value => types.isArrayBuffer(value)
        ? Buffer.from(value).toString("base64") : typeof value === "bigint" ? String(value) : value)) };
  } };
}

interface Reply {
  id: number;
  value: unknown;
  error?: { name: string; message: string; code?: string };
  transactionClosed: boolean;
}

/** Bundled entry owns its adjacent worker; source tests retain the source package import. */
export function gatewaySqliteWorkerEntry(moduleUrl: string): URL | string {
  const entry = new URL(moduleUrl);
  if (entry.pathname.endsWith("/dist-gateway/headless.mjs")) {
    // Do not fall back to a raw/source worker when a published artifact is incomplete.
    return new URL("./sqlite-worker.mjs", entry);
  }
  return createRequire(moduleUrl).resolve("#gateway-sqlite-worker");
}

class StoreThread {
  readonly worker: Worker;
  readonly exited: Promise<void>;
  private failure?: Error;
  private closing = false;
  private nextId = 0;
  private pending = new Map<number, { resolve(reply: Reply): void; reject(error: Error): void }>();

  constructor(config: GatewayStoreConfig) {
    this.worker = new Worker(gatewaySqliteWorkerEntry(import.meta.url), { workerData: config });
    this.worker.on("message", (reply: Reply) => {
      this.pending.get(reply.id)?.resolve(reply);
      this.pending.delete(reply.id);
      if (!this.pending.size && !this.closing) this.worker.unref();
    });
    this.worker.on("error", error => this.fail(error));
    this.exited = new Promise(resolve => this.worker.once("exit", () => {
      this.fail(new Error("Gateway store worker exited"));
      resolve();
    }));
    this.worker.unref();
  }

  private fail(error: Error) {
    this.failure = error;
    for (const pending of this.pending.values()) pending.reject(error);
    this.pending.clear();
  }

  async call<T>(operation: string, args: unknown[] = [], tx?: { closed: boolean }): Promise<T> {
    if (this.failure) throw this.failure;
    // A close reply acknowledges db.close(). The worker still has to close its
    // port and exit before the caller waiting on exited can finish.
    if (operation === "close") this.closing = true;
    const id = ++this.nextId;
    const reply = await new Promise<Reply>((resolve, reject) => {
      this.worker.ref();
      this.pending.set(id, { resolve, reject });
      try { this.worker.postMessage({ id, operation, args, inTransaction: !!tx }); }
      catch (error) {
        this.pending.delete(id);
        if (!this.pending.size && !this.closing) this.worker.unref();
        reject(error);
      }
    });
    if (tx) tx.closed ||= reply.transactionClosed;
    if (reply.error) throw Object.assign(new Error(reply.error.message), reply.error);
    return reply.value as T;
  }
}

/** SerializedGatewayClient owns admission and excludes other work throughout a transaction. */
export class ThreadClient implements Client {
  readonly protocol = "file";
  closed = false;
  private thread: StoreThread;
  constructor(private config: GatewayStoreConfig) { this.thread = new StoreThread(config); }
  get exited() { return this.thread.exited; }

  execute(stmt: InStatement, args?: InArgs) {
    return this.thread.call<WireResult>("execute", [stmt, args]).then(restoreResult);
  }
  batch(stmts: Array<InStatement | [string, InArgs?]>, mode?: TransactionMode) {
    return this.thread.call<WireResult[]>("batch", [stmts, mode]).then(results => results.map(restoreResult));
  }
  migrate(stmts: InStatement[]) {
    return this.thread.call<WireResult[]>("migrate", [stmts]).then(results => results.map(restoreResult));
  }
  executeMultiple(sql: string) { return this.thread.call<void>("executeMultiple", [sql]); }
  sync() { return this.thread.call<Replicated>("sync"); }

  async transaction(mode?: TransactionMode): Promise<Transaction> {
    const thread = this.thread;
    await thread.call("begin", [mode]);
    const state = { closed: false };
    const run = <T>(op: string, args: unknown[] = []) => state.closed
      ? Promise.reject(new Error("Gateway transaction is closed"))
      : thread.call<T>(op, args, state);
    return {
      get closed() { return state.closed; },
      execute: stmt => run<WireResult>("execute", [stmt]).then(restoreResult),
      batch: stmts => run<WireResult[]>("batch", [stmts]).then(results => results.map(restoreResult)),
      executeMultiple: sql => run<void>("executeMultiple", [sql]),
      commit: () => run<void>("commit"),
      rollback: () => run<void>("rollback"),
      close() {
        if (!state.closed) {
          void run<void>("closeTransaction").catch(() => {});
          state.closed = true;
        }
      },
    };
  }

  close() {
    if (this.closed) return;
    this.closed = true;
    void this.thread.call("close").catch(() => {});
  }
  reconnect() {
    if (this.closed) this.thread = new StoreThread(this.config);
    else void this.thread.call("reconnect").catch(() => {});
    this.closed = false;
  }
}
