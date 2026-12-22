import { isAbsolute, resolve } from "node:path";
import { lstatSync, statSync, type Stats } from "node:fs";
import { DatabaseSync } from "node:sqlite";
import type { Client } from "@libsql/client";
import type { PreparedProcessing } from "@shared/types";
import { parseLocalGatewayStoreUrl } from "../store/config";
import {
  collectConfiguredAdapterStateDbPaths,
  getPluginDbAdapterMetadata,
} from "../store/pluginDbClientAdapter";
import {
  classifyTransientStorageError,
  formatErrorForLog,
  sanitizeStatusErrorClass,
  type SafeStatusErrorClass,
} from "../store/storageErrors";
import { PersistentProcessRunner } from "./persistentProcessRunner";
import type { PersistentProcessRunnerOptions } from "./persistentProcessRunner";
import { parseProcessingRequest, prepareProcessing, ProcessingAdapterError } from "./processingAdapter";
import { processingJson, processingLane, ProcessingStore } from "./processingStore";
import { ProcessingPipeline, type ProcessingSubsystemHealth } from "./processingPipeline";
import { nextProcessingRetry } from "./processingTypes";
import type { ProcessingDefinition, ProcessingLimits, ProcessingOptionalExecutor, ProcessingRelease, StoredProcessingJob } from "./processingTypes";

const DEFAULT_RETRY_INITIAL_DELAY_MS = 250;
const DEFAULT_RETRY_MAX_DELAY_MS = 15_000;

export interface ProcessingResilienceStatus {
  status: "ok" | "degraded";
  lastError: SafeStatusErrorClass | null;
  since: number | null;
  consecutiveFailures: number;
  optional: ProcessingSubsystemHealth;
}

export interface ProcessingWorker {
  invoke(raw: unknown, options?: { signal?: AbortSignal }): Promise<unknown>;
  close(): Promise<void>;
  readonly closed: Promise<void>;
}
export interface ProcessingServiceOptions {
  db: Client;
  /** Dedicated local SQLite file, never the processing-state database. */
  ownershipUrl: string;
  definitions?: readonly ProcessingDefinition[];
  optionalExecutors?: readonly ProcessingOptionalExecutor[];
  limits?: Partial<ProcessingLimits>;
  runnerFactory?: (options: PersistentProcessRunnerOptions) => ProcessingWorker;
  now?: () => number;
  /** Initial backoff delay in ms after a transient storage failure. Default: 250. */
  retryInitialDelayMs?: number;
  /** Capped maximum backoff delay in ms after a transient storage failure. Default: 15000. */
  retryMaxDelayMs?: number;
}
interface Waiting {
  promise: Promise<PreparedProcessing>;
  resolve: (prepared: PreparedProcessing) => void;
  reject: (error: ProcessingAdapterError) => void;
}
function invalid(): never { throw new ProcessingAdapterError("invalid_request"); }
function token(value: unknown): asserts value is string {
  if (typeof value !== "string" || !value.trim() || Buffer.byteLength(value) > 4096
    || /[\u0000-\u001f\u007f-\u009f]/u.test(value)) invalid();
}
function validateDefinition(raw: ProcessingDefinition): ProcessingDefinition {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)
    || Object.keys(raw).some(key => !["generation", "events", "transform", "optional"].includes(key))) invalid();
  token(raw.generation);
  if (!Array.isArray(raw.events) || !raw.events.length || raw.events.length > 2
    || new Set(raw.events).size !== raw.events.length || raw.events.some(event => !["agent.input", "agent.output"].includes(event))) invalid();
  if (raw.transform !== undefined) {
    const t = raw.transform;
    if (!t || typeof t !== "object" || Object.keys(t).some(key => !["command", "generation", "env", "timeoutMs"].includes(key))
      || t.generation !== raw.generation || !Array.isArray(t.command) || !t.command.length
      || typeof t.command[0] !== "string" || !isAbsolute(t.command[0])
      || t.command.some(arg => typeof arg !== "string" || arg.includes("\0"))
      || (t.timeoutMs !== undefined && (!Number.isInteger(t.timeoutMs) || t.timeoutMs < 1 || t.timeoutMs > 30_000))
      || (t.env !== undefined && (!t.env || typeof t.env !== "object" || Array.isArray(t.env)
        || Object.entries(t.env).some(([key, value]) => !/^[A-Za-z_][A-Za-z0-9_]*$/.test(key) || typeof value !== "string" || value.includes("\0"))))) invalid();
  }
  if (raw.optional !== undefined) {
    if (!raw.optional || typeof raw.optional !== "object" || Object.keys(raw.optional).sort().join(",") !== "generation,identity") invalid();
    token(raw.optional.identity); token(raw.optional.generation);
  }
  if (!raw.transform && !raw.optional) invalid();
  return structuredClone(raw);
}

/** Gateway-owned local hook service. Core writes ONLY between prepareJob and finishJob.
 * Constructor definitions are immutable integration configuration, not a filesystem registry.
 * Process-lifetime SQLite exclusion covers service owners. A SIGKILLed owner can leave detached
 * P2 callback descendants alive: parent-loss supervision is a separate attachment, not promised here.
 */
export class ProcessingService {
  readonly store: ProcessingStore;
  private readonly definitions = new Map<string, ProcessingDefinition>();
  private readonly workers = new Map<string, ProcessingWorker>();
  private readonly waiting = new Map<string, Waiting>();
  private readonly active = new Map<string, { promise: Promise<void>; abort: AbortController }>();
  private readonly pipeline: ProcessingPipeline;
  private readonly now: () => number;
  private owner?: DatabaseSync;
  private started = false;
  private starting?: Promise<void>;
  private stopping = false;
  private closing?: Promise<void>;
  private pumping?: Promise<void>;
  private timer?: ReturnType<typeof setTimeout>;
  private backoffTimer?: ReturnType<typeof setTimeout>;
  private fault?: ProcessingAdapterError;
  private faultSince: number | null = null;
  private wakePending = false;
  private readonly retryInitialDelayMs: number;
  private readonly retryMaxDelayMs: number;
  private readonly degraded: ProcessingSubsystemHealth = {
    status: "ok",
    lastError: null,
    since: null,
    consecutiveFailures: 0,
  };
  private readonly mainSlots: number;
  private calls = 0;
  private callBytes = 0;
  private readonly callLanes = new Map<string, { items: number; bytes: number }>();
  private readonly controls = new Set<Promise<unknown>>();
  constructor(private readonly options: ProcessingServiceOptions) {
    this.options = { ...options };
    this.store = new ProcessingStore(options.db, options.limits); this.now = options.now ?? Date.now;
    this.retryInitialDelayMs = Math.max(1, options.retryInitialDelayMs ?? DEFAULT_RETRY_INITIAL_DELAY_MS);
    this.retryMaxDelayMs = Math.max(
      this.retryInitialDelayMs,
      options.retryMaxDelayMs ?? DEFAULT_RETRY_MAX_DELAY_MS,
    );
    const definitions = options.definitions ?? []; const executors = options.optionalExecutors ?? [];
    if (!Array.isArray(definitions) || !Array.isArray(executors)
      || definitions.length > this.store.limits.mainItems || executors.length > this.store.limits.optionalItems) invalid();
    for (const raw of definitions) {
      const definition = validateDefinition(raw); if (this.definitions.has(definition.generation)) invalid();
      this.definitions.set(definition.generation, definition);
    }
    for (const executor of executors) {
      if (!executor || typeof executor.execute !== "function" || typeof executor.close !== "function") invalid();
      token(executor.destination?.identity); token(executor.destination?.generation);
      if (Object.keys(executor.destination).sort().join(",") !== "generation,identity") invalid();
    }
    this.pipeline = new ProcessingPipeline(this.store, executors, this.now, {
      retryInitialDelayMs: this.retryInitialDelayMs,
      retryMaxDelayMs: this.retryMaxDelayMs,
    });
    // Side callbacks reserve one of the <=8 generic worker slots, never all transform slots.
    this.mainSlots = this.store.limits.workerSlots - Number(executors.length > 0);
    if (definitions.some(def => def.transform) && this.mainSlots < 1) invalid();
    if (definitions.length && (!options.ownershipUrl.startsWith("file:") || !isAbsolute(options.ownershipUrl.slice(5)))) invalid();
  }
  start(): Promise<void> {
    if (this.stopping) return Promise.reject(new ProcessingAdapterError("unavailable"));
    if (this.started) return Promise.resolve();
    return this.starting ??= this.open().finally(() => { this.starting = undefined; });
  }
  private async open(): Promise<void> {
    if (!this.definitions.size) { this.started = true; return; }
    const location = parseLocalGatewayStoreUrl(this.options.ownershipUrl);
    if (location.kind !== "file") invalid();
    const stateFiles: string[] = [];
    const adapterMeta = getPluginDbAdapterMetadata(this.options.db);
    if (adapterMeta) {
      const guardedPaths = collectConfiguredAdapterStateDbPaths(adapterMeta, process.env);
      if (guardedPaths.length === 0) invalid();
      for (const file of guardedPaths) {
        if (resolve(file) === resolve(location.path)) invalid();
        stateFiles.push(file);
      }
    } else {
      const databases = await this.options.db.execute("PRAGMA database_list");
      for (const row of databases.rows) {
        if (typeof row.file === "string" && row.file) {
          if (resolve(row.file) === resolve(location.path)) invalid();
          stateFiles.push(row.file);
        }
      }
    }
    const aliasesState = (candidate: Stats) => stateFiles.some((file) => {
      const state = statSync(file, { throwIfNoEntry: false });
      return Boolean(state && candidate.dev === state.dev && candidate.ino === state.ino);
    });
    let owner: DatabaseSync | undefined;
    try {
      const ownerLink = lstatSync(location.path, { throwIfNoEntry: false });
      if (ownerLink?.isSymbolicLink()) invalid();
      // Closing a connection to the same inode can clear this process's state DB write lock.
      // Reject a known alias before opening it through a second SQLite library.
      const ownerFile = statSync(location.path, { throwIfNoEntry: false });
      if (ownerFile && aliasesState(ownerFile)) invalid();
      owner = new DatabaseSync(location.path, { timeout: 0 });
      if (lstatSync(location.path, { throwIfNoEntry: false })?.isSymbolicLink()) invalid();
      if (aliasesState(statSync(location.path))) invalid();
      // A native SQLite connection owns only this lifetime lock. exec() avoids keeping libSQL
      // statement handles alive after the processing service releases ownership.
      owner.exec(`
        CREATE TABLE IF NOT EXISTS gateway_processing_owner (singleton INTEGER PRIMARY KEY CHECK(singleton=1));
        BEGIN IMMEDIATE;
        INSERT INTO gateway_processing_owner VALUES(1) ON CONFLICT(singleton) DO NOTHING;
      `);
      // T-1868 Slice 3b: even after a crash or lock release, refuse waking legacy jobs while a
      // durable cutover generation fence is active (draining / fenced / cutover_complete).
      // Startup succeeds only when no fence exists or explicit rollback recorded 'rolled_back'.
      const fenceTable = owner
        .prepare(
          "SELECT 1 AS ok FROM sqlite_master WHERE type = 'table' AND name = 'gateway_cutover_generation_fence' LIMIT 1",
        )
        .get() as { ok?: number } | undefined;
      if (fenceTable?.ok === 1) {
        const fenceRow = owner
          .prepare("SELECT phase FROM gateway_cutover_generation_fence WHERE singleton = 1 LIMIT 1")
          .get() as { phase?: string } | undefined;
        if (fenceRow && fenceRow.phase !== "rolled_back") {
          throw new ProcessingAdapterError("unavailable");
        }
      }
      const unresolvedTable = owner
        .prepare(
          "SELECT 1 AS ok FROM sqlite_master WHERE type = 'table' AND name = 'gateway_cutover_unresolved_effects' LIMIT 1",
        )
        .get() as { ok?: number } | undefined;
      if (unresolvedTable?.ok === 1) {
        const unresolved = owner
          .prepare("SELECT COUNT(*) AS n FROM gateway_cutover_unresolved_effects")
          .get() as { n: number };
        if (Number(unresolved.n) > 0) {
          throw new ProcessingAdapterError("unavailable");
        }
      }
      this.owner = owner;
      await this.store.listJobs(); await this.store.listHandoffs();
      if (this.stopping) throw new ProcessingAdapterError("unavailable");
      this.started = true; this.wake(); this.pipeline.wake();
    } catch (error) {
      this.closeOwner(owner);
      throw error instanceof ProcessingAdapterError ? error : new ProcessingAdapterError("unavailable");
    }
  }

  private closeOwner(owner = this.owner): void {
    this.owner = undefined;
    if (!owner) return;
    try { owner.exec("ROLLBACK"); } catch { /* No transaction if acquisition failed. */ }
    owner.close();
  }
  private ready(): void {
    if (!this.started || this.stopping) throw new ProcessingAdapterError("unavailable");
    if (this.fault) throw this.fault;
  }
  async prepareJob(raw: unknown, options: { signal?: AbortSignal } = {}): Promise<PreparedProcessing> {
    this.ready(); const request = parseProcessingRequest(raw);
    const definition = this.definitions.get(request.generation);
    if (!definition || !definition.events.includes(request.event)) throw new ProcessingAdapterError("unavailable");
    const lane = processingLane(request); const size = Buffer.byteLength(processingJson(request)) + 128;
    const l = this.store.limits; const own = this.callLanes.get(lane) ?? { items: 0, bytes: 0 };
    if (this.calls >= l.mainItems || this.callBytes + size > l.mainBytes
      || own.items >= l.laneItems || own.bytes + size > l.laneBytes) throw new ProcessingAdapterError("backpressure");
    this.calls++; this.callBytes += size; own.items++; own.bytes += size; this.callLanes.set(lane, own);
    try { return await this.prepare(request, options); }
    finally {
      this.calls--; this.callBytes -= size; own.items--; own.bytes -= size;
      if (!own.items) this.callLanes.delete(lane);
    }
  }
  private async prepare(request: ReturnType<typeof parseProcessingRequest>, options: { signal?: AbortSignal }): Promise<PreparedProcessing> {
    const definition = this.definitions.get(request.generation);
    if (!definition || !definition.events.includes(request.event)) throw new ProcessingAdapterError("unavailable");
    if (options.signal?.aborted) throw new ProcessingAdapterError("unavailable");
    const row = await this.store.admit(request); this.ready();
    if (row.prepared) return row.prepared;
    if (row.terminal) throw new ProcessingAdapterError(row.error!);
    let wait = this.waiting.get(request.invocationId);
    if (!wait) {
      if (this.waiting.size >= this.store.limits.mainItems) throw new ProcessingAdapterError("backpressure");
      let resolve!: Waiting["resolve"]; let reject!: Waiting["reject"];
      const promise = new Promise<PreparedProcessing>((yes, no) => { resolve = yes; reject = no; });
      wait = { promise, resolve, reject }; this.waiting.set(request.invocationId, wait);
    }
    this.wake();
    // Cancellation withdraws the caller's wait, not durable accepted work. Active runner abort
    // fences/joins before rejecting. Queued work remains ordered and may execute after disposition.
    if (options.signal) {
      const signal = options.signal; const shared = wait.promise;
      return new Promise<PreparedProcessing>((resolve, reject) => {
        const abort = () => {
          const active = this.active.get(request.invocationId);
          if (active) active.abort.abort();
          else { signal.removeEventListener("abort", abort); reject(new ProcessingAdapterError("unavailable")); }
        };
        signal.addEventListener("abort", abort, { once: true });
        void shared.then(resolve, reject).finally(() => signal.removeEventListener("abort", abort));
        if (signal.aborted) abort();
      });
    }
    return wait.promise;
  }
  private control<T>(operation: () => Promise<T>): Promise<T> {
    this.ready();
    if (this.controls.size >= 32) return Promise.reject(new ProcessingAdapterError("backpressure"));
    const promise = operation().finally(() => { this.controls.delete(promise); });
    this.controls.add(promise); return promise;
  }
  finishJob(raw: unknown) { return this.control(() => this.finish(raw)); }
  private async finish(raw: unknown) {
    this.ready(); const id = (raw as { invocationId?: unknown })?.invocationId;
    const row = typeof id === "string" ? await this.store.get(id) : undefined;
    if (!row?.prepared) throw new ProcessingAdapterError("invalid_request");
    const definition = this.definitions.get(row.request.generation);
    if (!definition) throw new ProcessingAdapterError("unavailable");
    const target = definition.optional;
    const result = await this.store.finish(raw, target, !!target && this.pipeline.available(target));
    this.wake(); this.pipeline.wake(); return result;
  }
  releaseCoreWork(raw: ProcessingRelease): Promise<void> { return this.control(() => this.release(raw)); }
  private async release(raw: ProcessingRelease): Promise<void> {
    this.ready(); if (!this.owner) throw new ProcessingAdapterError("unavailable"); await this.pumping;
    if (this.active.has(raw.invocationId)) throw new ProcessingAdapterError("backpressure");
    await this.store.release(raw);
    this.waiting.get(raw.invocationId)?.reject(new ProcessingAdapterError("unavailable")); this.waiting.delete(raw.invocationId);
    this.wake();
  }
  releaseHandoff(id: string): Promise<void> { return this.control(() => this.retireSide(id)); }
  private async retireSide(id: string): Promise<void> {
    this.ready(); if (!this.owner) throw new ProcessingAdapterError("unavailable");
    await this.store.releaseHandoff(id); this.pipeline.wake();
  }
  async status() {
    this.ready(); return { jobs: await this.store.listJobs(), handoffs: await this.store.listHandoffs(),
      workers: this.workers.size, active: this.active.size, optionalError: this.pipeline.error?.code };
  }
  health(): ProcessingResilienceStatus {
    const optional = this.pipeline.health();
    if (this.fault) {
      return {
        status: "degraded",
        lastError: sanitizeStatusErrorClass(this.fault, "integrity_failure"),
        since: this.faultSince,
        consecutiveFailures: Math.max(1, this.degraded.consecutiveFailures),
        optional,
      };
    }
    if (this.degraded.status === "degraded") {
      return { ...this.degraded, optional };
    }
    if (optional.status === "degraded") {
      return {
        status: "degraded",
        lastError: optional.lastError,
        since: optional.since,
        consecutiveFailures: optional.consecutiveFailures,
        optional,
      };
    }
    return {
      status: "ok",
      lastError: null,
      since: null,
      consecutiveFailures: 0,
      optional,
    };
  }
  private latchFault(error: unknown): void {
    this.fault = error instanceof ProcessingAdapterError ? error : new ProcessingAdapterError("integrity_failure");
    this.faultSince ??= this.now();
    for (const wait of this.waiting.values()) wait.reject(this.fault);
    this.waiting.clear();
  }
  private handleStorageFailure(error: unknown, invocationId?: string): boolean {
    const storageClass = classifyTransientStorageError(error);
    if (!storageClass) return false;
    this.degraded.status = "degraded";
    this.degraded.lastError = storageClass;
    this.degraded.since ??= this.now();
    this.degraded.consecutiveFailures += 1;
    process.stderr.write(
      `[gateway:hooks:processing] degraded (attempt ${this.degraded.consecutiveFailures}): ${formatErrorForLog(error, {
        component: "hooks.processing",
        operation: "pump",
        ...(invocationId ? { entityId: invocationId } : {}),
        fallbackClass: "hook_processing_error",
      })}\n`,
    );
    const unavailable = new ProcessingAdapterError("unavailable");
    if (invocationId) {
      this.waiting.get(invocationId)?.reject(unavailable);
      this.waiting.delete(invocationId);
    } else {
      for (const wait of this.waiting.values()) wait.reject(unavailable);
      this.waiting.clear();
    }
    if (this.stopping) return true;
    clearTimeout(this.timer);
    this.timer = undefined;
    clearTimeout(this.backoffTimer);
    const exponent = Math.min(this.degraded.consecutiveFailures - 1, 20);
    const delay = Math.min(this.retryInitialDelayMs * (2 ** exponent), this.retryMaxDelayMs);
    this.backoffTimer = setTimeout(() => {
      this.backoffTimer = undefined;
      if (!this.stopping) this.wake();
    }, delay);
    this.backoffTimer.unref?.();
    return true;
  }
  private clearDegraded(): void {
    if (this.degraded.status === "ok" && this.degraded.consecutiveFailures === 0) return;
    this.degraded.status = "ok";
    this.degraded.lastError = null;
    this.degraded.since = null;
    this.degraded.consecutiveFailures = 0;
  }
  private wake(delay = 0): void {
    if (!this.started || this.stopping || this.fault || this.backoffTimer) return;
    if (this.pumping) { this.wakePending = true; return; }
    clearTimeout(this.timer);
    this.timer = setTimeout(() => {
      this.timer = undefined;
      this.pumping = this.pump().catch(error => {
        if (this.handleStorageFailure(error)) return;
        this.latchFault(error);
      }).finally(() => {
        this.pumping = undefined;
        if (this.wakePending && !this.backoffTimer) { this.wakePending = false; this.wake(); }
      });
    }, delay);
  }
  private async pump(): Promise<void> {
    const jobs = await this.store.listJobs(); if (this.stopping) return;
    const lanes = new Set<string>(); let retryDelay = this.store.limits.retryMaxMs; let retrying = false;
    let launched = false;
    for (const job of jobs) {
      if (this.stopping) return;
      if (job.finish) continue;
      if (lanes.has(job.lane)) continue; lanes.add(job.lane);
      if (job.prepared || job.terminal || this.active.has(job.request.invocationId)) continue;
      if (job.nextRetry > this.now()) { retrying = true; retryDelay = Math.min(retryDelay, job.nextRetry - this.now()); continue; }
      if (!this.definitions.get(job.request.generation)?.transform) {
        // Identity/no-handler work has no callback worker. Serialize its short DB preparation
        // in this pump rather than occupying the reserved optional callback slot.
        launched = true;
        await this.execute(job, new AbortController().signal);
        this.clearDegraded();
        continue;
      }
      if (this.active.size >= this.mainSlots) { retrying = true; continue; }
      launched = true;
      const abort = new AbortController(); const id = job.request.invocationId;
      let storageDegraded = false;
      const promise = this.execute(job, abort.signal).then(() => {
        this.clearDegraded();
      }).catch(error => {
        if (this.handleStorageFailure(error, id)) {
          storageDegraded = true;
          return;
        }
        this.latchFault(error);
      }).finally(() => {
        this.active.delete(id);
        if (!storageDegraded) this.wake();
      });
      this.active.set(id, { promise, abort });
    }
    if (!launched) this.clearDegraded();
    if (retrying && !this.backoffTimer) this.timer = setTimeout(() => this.wake(), Math.max(1, retryDelay));
  }
  private worker(definition: ProcessingDefinition): ProcessingWorker {
    let worker = this.workers.get(definition.generation);
    if (worker) return worker;
    if (this.workers.size >= this.mainSlots) throw new ProcessingAdapterError("backpressure");
    worker = this.options.runnerFactory?.(structuredClone(definition.transform!)) ?? new PersistentProcessRunner(definition.transform!);
    this.workers.set(definition.generation, worker); const current = worker;
    void worker.closed.then(() => { if (this.workers.get(definition.generation) === current) this.workers.delete(definition.generation); this.wake(); });
    return worker;
  }
  private async execute(job: StoredProcessingJob, signal: AbortSignal): Promise<void> {
    const id = job.request.invocationId; const attempts = Math.min(Number.MAX_SAFE_INTEGER, job.attempts + 1);
    await this.store.updateJob(id, { attempts, nextRetry: job.nextRetry });
    let prepared: PreparedProcessing | undefined;
    let failure: ProcessingAdapterError | undefined;
    try {
      const definition = this.definitions.get(job.request.generation);
      if (!definition || !definition.events.includes(job.request.event)) throw new ProcessingAdapterError("unavailable");
      prepared = await prepareProcessing(job.request, definition.transform
        ? request => this.worker(definition).invoke(request, { signal }) : null);
    } catch (error) {
      failure = error instanceof ProcessingAdapterError ? error : new ProcessingAdapterError("unavailable");
    }
    if (prepared) {
      await this.store.savePrepared(id, prepared);
      this.waiting.get(id)?.resolve(prepared); this.waiting.delete(id);
    } else {
      const err = failure ?? new ProcessingAdapterError("unavailable");
      await this.store.updateJob(id, {
        attempts,
        nextRetry: err.retryable ? nextProcessingRetry(attempts, this.now(), this.store.limits) : 0,
        error: err.code,
        ...(!err.retryable ? { terminal: true as const } : {}),
      });
      this.waiting.get(id)?.reject(err); this.waiting.delete(id);
    }
  }
  /** Abort and actually join active callbacks. Durable queued jobs remain owned, not "drained". */
  close(): Promise<void> { return this.closing ??= this.join(); }
  private async join(): Promise<void> {
    this.stopping = true;
    clearTimeout(this.timer); this.timer = undefined;
    clearTimeout(this.backoffTimer); this.backoffTimer = undefined;
    await this.starting?.catch(() => {}); await this.pumping;
    for (const task of this.active.values()) task.abort.abort();
    const workers = [...this.workers.values()].flatMap(worker => [worker.close(), worker.closed]);
    await Promise.all([...workers, this.pipeline.close(), ...[...this.active.values()].map(task => task.promise),
      ...[...this.controls].map(promise => promise.catch(() => {}))]);
    for (const wait of this.waiting.values()) wait.reject(new ProcessingAdapterError("unavailable")); this.waiting.clear();
    this.workers.clear();
    this.closeOwner();
    this.started = false;
  }
}
