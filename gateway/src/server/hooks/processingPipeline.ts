import {
  classifyTransientStorageError,
  formatErrorForLog,
  sanitizeStatusErrorClass,
  type SafeStatusErrorClass,
} from "../store/storageErrors";
import { ProcessingAdapterError } from "./processingAdapter";
import { destinationKey, ProcessingStore } from "./processingStore";
import { nextProcessingRetry } from "./processingTypes";
import type { ProcessingOptionalExecutor, StoredProcessingSideWork } from "./processingTypes";

const DEFAULT_RETRY_INITIAL_DELAY_MS = 250;
const DEFAULT_RETRY_MAX_DELAY_MS = 15_000;

export interface ProcessingPipelineOptions {
  retryInitialDelayMs?: number;
  retryMaxDelayMs?: number;
}

export interface ProcessingSubsystemHealth {
  status: "ok" | "degraded";
  lastError: SafeStatusErrorClass | null;
  since: number | null;
  consecutiveFailures: number;
}

/** One reserved generic side slot, independently budgeted and ordered by exact destination/binding.
 * No stream, reconnect client, PACT import, native receipt interpretation or cumulative retry limit.
 * Abort is a request only: close waits both execute settlement and the executor's actual join.
 */
export class ProcessingPipeline {
  private timer?: ReturnType<typeof setTimeout>;
  private backoffTimer?: ReturnType<typeof setTimeout>;
  private pumping?: Promise<void>;
  private active?: { promise: Promise<void>; abort: AbortController };
  private stopping = false;
  private closing?: Promise<void>;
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
  private readonly executors = new Map<string, ProcessingOptionalExecutor>();
  constructor(
    private readonly store: ProcessingStore,
    executors: readonly ProcessingOptionalExecutor[],
    private readonly now: () => number = Date.now,
    options: ProcessingPipelineOptions = {},
  ) {
    this.retryInitialDelayMs = Math.max(1, options.retryInitialDelayMs ?? DEFAULT_RETRY_INITIAL_DELAY_MS);
    this.retryMaxDelayMs = Math.max(
      this.retryInitialDelayMs,
      options.retryMaxDelayMs ?? DEFAULT_RETRY_MAX_DELAY_MS,
    );
    for (const executor of executors) {
      const key = destinationKey(executor.destination);
      if (this.executors.has(key)) throw new ProcessingAdapterError("invalid_request");
      this.executors.set(key, executor);
    }
  }
  available(target: { identity: string; generation: string }): boolean { return this.executors.has(destinationKey(target)); }
  get error(): ProcessingAdapterError | undefined { return this.fault; }
  health(): ProcessingSubsystemHealth {
    if (this.fault) {
      return {
        status: "degraded",
        lastError: sanitizeStatusErrorClass(this.fault, "integrity_failure"),
        since: this.faultSince,
        consecutiveFailures: Math.max(1, this.degraded.consecutiveFailures),
      };
    }
    return { ...this.degraded };
  }
  wake(delay = 0): void {
    if (this.stopping || this.fault || this.active || this.backoffTimer) return;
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
  private latchFault(error: unknown): void {
    this.fault = error instanceof ProcessingAdapterError ? error : new ProcessingAdapterError("integrity_failure");
    this.faultSince ??= this.now();
  }
  private handleStorageFailure(error: unknown): boolean {
    const storageClass = classifyTransientStorageError(error);
    if (!storageClass) return false;
    this.degraded.status = "degraded";
    this.degraded.lastError = storageClass;
    this.degraded.since ??= this.now();
    this.degraded.consecutiveFailures += 1;
    process.stderr.write(
      `[gateway:hooks:pipeline] degraded (attempt ${this.degraded.consecutiveFailures}): ${formatErrorForLog(error, {
        component: "hooks.pipeline",
        operation: "pump",
        fallbackClass: "hook_processing_error",
      })}\n`,
    );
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
  private async pump(): Promise<void> {
    const rows = await this.store.listHandoffs();
    if (this.stopping) return;
    const lanes = new Set<string>(); let delay = this.store.limits.retryMaxMs; let pending = false;
    for (const row of rows) {
      if (row.state !== "pending" || lanes.has(row.lane)) continue;
      lanes.add(row.lane); pending = true;
      if (row.nextRetry > this.now()) { delay = Math.min(delay, row.nextRetry - this.now()); continue; }
      const abort = new AbortController();
      let storageDegraded = false;
      const promise = this.execute(row, abort.signal).then(() => {
        this.clearDegraded();
      }).catch(error => {
        if (this.handleStorageFailure(error)) {
          storageDegraded = true;
          return;
        }
        this.latchFault(error);
      }).finally(() => {
        this.active = undefined;
        if (!storageDegraded) this.wake();
      });
      this.active = { promise, abort }; return;
    }
    this.clearDegraded();
    if (pending) {
      // pump's finally clears the in-flight marker before scheduling another wake.
      this.timer = setTimeout(() => this.wake(), Math.max(1, delay));
    }
  }
  private async execute(row: StoredProcessingSideWork, signal: AbortSignal): Promise<void> {
    const attempts = Math.min(Number.MAX_SAFE_INTEGER, row.attempts + 1);
    // Durable attempt before calling user code. There is no claim of external exactly-once execution.
    await this.store.updateHandoff(row.payload.handoffId, { attempts, nextRetry: row.nextRetry, state: "pending" });
    let failure: ProcessingAdapterError | undefined;
    try {
      const executor = this.executors.get(destinationKey(row.payload.destination));
      if (!executor) throw new ProcessingAdapterError("unavailable");
      await executor.execute(structuredClone(row.payload), { signal });
    } catch (error) {
      failure = error instanceof ProcessingAdapterError ? error : new ProcessingAdapterError("invalid_result");
    }
    if (!failure) {
      await this.store.updateHandoff(row.payload.handoffId, { attempts, nextRetry: 0, state: "completed" });
    } else {
      await this.store.updateHandoff(row.payload.handoffId, {
        attempts,
        nextRetry: failure.retryable ? nextProcessingRetry(attempts, this.now(), this.store.limits) : 0,
        state: failure.retryable ? "pending" : "terminal",
        error: failure.code,
      });
    }
  }
  close(): Promise<void> {
    return this.closing ??= this.join();
  }
  private async join(): Promise<void> {
    this.stopping = true;
    clearTimeout(this.timer); this.timer = undefined;
    clearTimeout(this.backoffTimer); this.backoffTimer = undefined;
    this.active?.abort.abort();
    await this.pumping;
    // close may make execute settle, but neither is assumed to kill arbitrary JS callbacks.
    const joining = [...this.executors.values()].map(executor => executor.close());
    await Promise.all([...joining, ...(this.active ? [this.active.promise] : [])]);
    this.executors.clear();
  }
}
