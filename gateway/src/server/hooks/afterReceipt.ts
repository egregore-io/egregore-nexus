import { createHash, randomUUID } from "node:crypto";

import type { Client } from "@libsql/client";
import type {
  HookAfterReceiptRequest,
  HookAfterReceiptResult,
  HookExecutedBy,
  HookMessage,
  MessageMetadataMergeRequest,
  SendTarget,
} from "@shared/types";

import type { CanonicalProjectionEvent } from "../projection/apply";
import { GATEWAY_SERVICE_IPC_CALLER, callDaemonQuery, type DaemonIpcCaller } from "../daemon/ipc";
import {
  formatErrorForLog,
  sanitizeStatusErrorClass,
  type SafeStatusErrorClass,
} from "../store/storageErrors";
import { isPluginDbClientAdapter } from "../store/pluginDbClientAdapter";
import {
  countAfterCommitObligations,
  DEFAULT_AFTER_COMMIT_OBLIGATION_PAGE_SIZE,
  listAfterCommitObligations,
  settleAfterCommitObligation,
  settleAfterCommitObligationByMessageId,
  type AfterCommitObligationCursor,
  type AfterCommitObligationRecord,
  type AfterCommitObligationState,
} from "../store/repos/afterCommitObligations";
import { isPlainObject } from "./merge";
import {
  DEFAULT_PENDING_RECEIPT_PAGE_SIZE,
  HookAuditStore,
  type HookReceiptCursor,
  type HookReceiptRecord,
  type MergeAttemptReservation,
} from "./store";
import {
  HotCacheConsumerRunner,
  type HotCacheStore,
} from "../recording/hotCacheSqlite";

const AFTER_RECEIPT_HOTCACHE_LANE = "after-receipt";

const DEFAULT_RETRY_INITIAL_DELAY_MS = 250;
const DEFAULT_RETRY_MAX_DELAY_MS = 15_000;
const DEFAULT_MAX_MERGE_ATTEMPTS = 20;
const MAX_MERGE_PROGRESS_ENTRIES = 10_000;
const DAEMON_RPC_NOT_FOUND_CODE = -32003;

interface MergeProgress {
  mergeAttempts: number;
  pendingAbandonReason?: string;
  pendingAckedAt?: number;
}

export type AfterReceiptStatus = "ignored" | "pending" | "completed" | "abandoned";

export interface HookReceiptStatus {
  status: "ok" | "degraded";
  lastError: SafeStatusErrorClass | null;
  since: number | null;
  consecutiveFailures: number;
  pendingCount: number;
  abandonedCount: number;
}

export interface AfterReceiptProcessorOptions {
  execute(request: HookAfterReceiptRequest): Promise<HookAfterReceiptResult>;
  mergeDaemon(request: MessageMetadataMergeRequest): Promise<unknown>;
  now?: () => number;
  generation?: () => string;
  /** Initial backoff delay in ms for runtime pending-receipt retries. Default: 250. */
  retryInitialDelayMs?: number;
  /** Capped maximum backoff delay in ms for runtime pending-receipt retries. Default: 15000. */
  retryMaxDelayMs?: number;
  /** Maximum transient daemon-merge attempts before marking a receipt abandoned. Default: 20. */
  maxMergeAttempts?: number;
  /** Soft cap for non-essential entries in the in-memory merge settlement cache. Default: 10000. */
  maxMergeProgressEntries?: number;
  /** Optional HotCacheStore for raw-first non-blocking after-receipt cursor consumption. */
  hotCache?: HotCacheStore;
  /**
   * Optional predicate returning whether at least one enabled `after_receipt` hook is currently
   * registered. When `false`, `accept()` skips durable evaluation/completion/merge-lease writes
   * (settling any pre-recorded after-commit obligation only if `obligationRecorded !== false`).
   */
  hasEnabledHooks?: () => boolean;
}

const gatewayCaller: DaemonIpcCaller = GATEWAY_SERVICE_IPC_CALLER;

/**
 * Shared single-flight registry keyed by DB client so concurrent dispatchers
 * (including overlapping processor instances sharing a client) cannot race on
 * the same messageId while a merge RPC is still in flight.
 */
const sharedRunningByDb = new WeakMap<Client, Map<string, Promise<AfterReceiptStatus>>>();

function getSharedRunningMap(db: Client): Map<string, Promise<AfterReceiptStatus>> {
  let map = sharedRunningByDb.get(db);
  if (!map) {
    map = new Map<string, Promise<AfterReceiptStatus>>();
    sharedRunningByDb.set(db, map);
  }
  return map;
}

interface LiveMergeOwnerState {
  readonly pid: number;
  readonly inFlight: Map<string, Promise<AfterReceiptStatus>>;
}

/**
 * Live in-process owner registry for durable `gateway_hook_receipt_merge_inflight` leases.
 * Allows staggered or concurrent dispatchers using distinct `Client` handles (including
 * proxies or separate connections to the same DB) to observe an active in-flight merge
 * and join its completion promise without polling, while still allowing crash recovery
 * and clean processor replacement once an owner closes or dies.
 */
const liveMergeOwners = new Map<string, LiveMergeOwnerState>();

function isProcessAlive(pid: number): boolean {
  if (!Number.isSafeInteger(pid) || pid <= 0) return false;
  if (pid === process.pid) return true;
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    const code = (error as NodeJS.ErrnoException | undefined)?.code;
    return code === "EPERM";
  }
}

export function createDaemonHookMetadataMerger(options: { nexusHome?: string } = {}) {
  return (request: MessageMetadataMergeRequest): Promise<unknown> =>
    callDaemonQuery("hook.metadata.merge", request, gatewayCaller, {
      ...(options.nexusHome ? { nexusHome: options.nexusHome } : {}),
    });
}

export class AfterReceiptProcessor {
  readonly #audit: HookAuditStore;
  readonly #ownerId = `ar_${process.pid}_${randomUUID()}`;
  readonly #inFlightMerges = new Map<string, Promise<AfterReceiptStatus>>();
  #inflightTableReady = false;
  readonly #now: () => number;
  readonly #admitted = new Set<Promise<unknown>>();
  readonly #running = new Map<string, Promise<AfterReceiptStatus>>();
  readonly #mergeProgress = new Map<string, MergeProgress>();
  readonly #retryInitialDelayMs: number;
  readonly #retryMaxDelayMs: number;
  readonly #maxMergeAttempts: number;
  readonly #maxMergeProgressEntries: number;
  #retryTimer?: ReturnType<typeof setTimeout>;
  #retryInFlight?: Promise<number>;
  #hotCacheConsumer?: HotCacheConsumerRunner;
  #closed = false;
  readonly #state: HookReceiptStatus = {
    status: "ok",
    lastError: null,
    since: null,
    consecutiveFailures: 0,
    pendingCount: 0,
    abandonedCount: 0,
  };

  constructor(
    private readonly db: Client,
    private readonly options: AfterReceiptProcessorOptions,
  ) {
    this.#audit = new HookAuditStore(db);
    this.#now = options.now ?? Date.now;
    this.#retryInitialDelayMs = Math.max(
      1,
      options.retryInitialDelayMs ?? DEFAULT_RETRY_INITIAL_DELAY_MS,
    );
    this.#retryMaxDelayMs = Math.max(
      this.#retryInitialDelayMs,
      options.retryMaxDelayMs ?? DEFAULT_RETRY_MAX_DELAY_MS,
    );
    const configuredMax = options.maxMergeAttempts ?? DEFAULT_MAX_MERGE_ATTEMPTS;
    this.#maxMergeAttempts = Number.isFinite(configuredMax)
      ? Math.max(1, Math.trunc(configuredMax))
      : DEFAULT_MAX_MERGE_ATTEMPTS;
    const configuredCacheMax = options.maxMergeProgressEntries ?? MAX_MERGE_PROGRESS_ENTRIES;
    this.#maxMergeProgressEntries = Number.isFinite(configuredCacheMax)
      ? Math.max(1, Math.trunc(configuredCacheMax))
      : MAX_MERGE_PROGRESS_ENTRIES;
    liveMergeOwners.set(this.#ownerId, {
      pid: process.pid,
      inFlight: this.#inFlightMerges,
    });
  }

  status(): HookReceiptStatus {
    return { ...this.#state };
  }

  /** Start the non-blocking (`blocking: false`) after-receipt HotCache consumer when attached. */
  async start(): Promise<void> {
    const hotCache = this.options.hotCache;
    if (!hotCache || hotCache.isClosed || this.#hotCacheConsumer || this.#closed) return;
    this.#hotCacheConsumer = new HotCacheConsumerRunner({
      store: hotCache,
      spec: {
        id: "after-receipt",
        blocking: false,
        lanes: (laneKey) => laneKey === AFTER_RECEIPT_HOTCACHE_LANE,
      },
      flushIntervalMs: 0,
      onBatch: async ({ rows }) => {
        for (const row of rows) {
          if (this.#closed) return;
          let parsed: {
            messageId?: string;
            invocationId?: string;
            original?: HookMessage;
            admitted?: boolean;
          };
          try {
            parsed = JSON.parse(row.payload.toString("utf8"));
          } catch {
            continue;
          }
          if (!parsed.messageId || !parsed.invocationId || !parsed.original) continue;
          const task = parsed.admitted
            ? this.#processAdmitted(parsed.messageId).catch(() => "pending" as const)
            : this.#acceptAdmitted(parsed.messageId, parsed.invocationId, parsed.original).catch(
                () => "pending" as const,
              );
          this.#admitted.add(task);
          void task.then(
            () => this.#admitted.delete(task),
            () => this.#admitted.delete(task),
          );
          await task;
        }
      },
    });
    await this.#hotCacheConsumer.start();
  }

  accept(
    event: CanonicalProjectionEvent,
    opts?: { obligationRecorded?: boolean },
  ): Promise<AfterReceiptStatus> {
    if (event.kind !== "message.accepted") return Promise.resolve("ignored");
    if (this.#closed) return Promise.reject(new Error("after_receipt processor is closed"));
    if (isNonHookableNotificationEvent(event)) {
      if (opts?.obligationRecorded === false) return Promise.resolve("ignored");
      return this.#trackAdmitted(this.#settleNonHookableNotification(event));
    }
    if (this.options.hasEnabledHooks && !this.options.hasEnabledHooks()) {
      if (opts?.obligationRecorded === false) return Promise.resolve("ignored");
      return this.#trackAdmitted(this.#settleNonHookableNotification(event));
    }
    const messageId = requiredString(event.payload, "messageId");
    const invocationId = receiptInvocationId(event.eventId, messageId);
    const original = projectionMessage(event.payload);
    const hotCache = this.options.hotCache;
    if (hotCache && !hotCache.isClosed && this.#hotCacheConsumer) {
      // Durably claim ownership in `gateway_hook_pipeline_evaluations` +
      // `gateway_hook_receipt_completion` BEFORE returning or settling
      // `gateway_after_commit_obligations`. If volatile HotCache rolls off or crashes
      // before its consumer runs, `retryPending()` recovers from durable storage.
      return this.#trackAdmitted(
        this.#acceptViaHotCache(hotCache, messageId, invocationId, original),
      );
    }
    // Register admitted work synchronously before the first await so close() owns and joins
    // the evaluation/claim prefix as well as active hook execution.
    return this.#trackAdmitted(this.#acceptAdmitted(messageId, invocationId, original));
  }

  #trackAdmitted<T>(task: Promise<T>): Promise<T> {
    this.#admitted.add(task);
    void task.then(
      () => this.#admitted.delete(task),
      () => this.#admitted.delete(task),
    );
    return task;
  }

  async #settleNonHookableNotification(
    event: CanonicalProjectionEvent,
  ): Promise<AfterReceiptStatus> {
    try {
      await settleAfterCommitObligation(this.db, event.eventId);
    } catch (error) {
      this.#recordFailure(error, "hook_receipt_error", "accept.notification", event.eventId);
      this.#scheduleRetry();
      throw error;
    }
    await this.#refreshAfterTerminal(false);
    return "completed";
  }

  async #admitDurable(
    messageId: string,
    invocationId: string,
    original: HookMessage,
  ): Promise<void> {
    try {
      await this.#audit.beginEvaluation({
        evaluationId: invocationId,
        messageId,
        event: "after_receipt",
        registryGeneration: this.options.generation?.() ?? "projection-v1",
        originalMessage: original,
        startedAt: this.#now(),
      });
      await this.#audit.claimReceipt(messageId, invocationId, this.#now());
    } catch (error) {
      this.#recordFailure(error, "hook_receipt_error", "accept.claim", messageId);
      this.#scheduleRetry();
      throw error;
    }
    // Durable ownership has transferred to gateway_hook_pipeline_evaluations +
    // gateway_hook_receipt_completion; settle any matching durable projection after-commit
    // obligation (best-effort; idempotent).
    await this.#safeSettleAfterCommitObligation(messageId);
  }

  async #acceptViaHotCache(
    hotCache: HotCacheStore,
    messageId: string,
    invocationId: string,
    original: HookMessage,
  ): Promise<AfterReceiptStatus> {
    await this.#admitDurable(messageId, invocationId, original);
    if (this.#closed || hotCache.isClosed || !this.#hotCacheConsumer) {
      await this.#refreshCounts(1);
      this.#scheduleRetry();
      return "pending";
    }
    try {
      hotCache.append({
        laneKey: AFTER_RECEIPT_HOTCACHE_LANE,
        eventKind: "after_receipt",
        invocationId,
        payload: { messageId, invocationId, original, admitted: true },
      });
    } catch (error) {
      // Durable claim already succeeded; schedule retry so the receipt is never lost even if
      // volatile HotCache rejects append (e.g. closed or full).
      this.#recordFailure(error, "hook_receipt_error", "accept.hotcache", messageId);
      await this.#refreshCounts(1);
      this.#scheduleRetry();
    }
    return "pending";
  }

  async #acceptAdmitted(
    messageId: string,
    invocationId: string,
    original: HookMessage,
  ): Promise<AfterReceiptStatus> {
    await this.#admitDurable(messageId, invocationId, original);
    return this.#processAdmitted(messageId);
  }

  async #processAdmitted(messageId: string): Promise<AfterReceiptStatus> {
    if (this.#closed) {
      await this.#refreshCounts(1);
      return "pending";
    }
    let status: AfterReceiptStatus;
    try {
      status = await this.#exclusive(messageId, () => this.#process(messageId));
    } catch (error) {
      this.#recordFailure(error, "hook_receipt_error", "accept.process", messageId);
      await this.#refreshCounts(1);
      this.#scheduleRetry();
      throw error;
    }
    if (status === "pending") {
      await this.#refreshCounts(1);
      this.#scheduleRetry();
    } else if (status === "completed" || status === "abandoned") {
      await this.#refreshAfterTerminal(status === "abandoned");
    }
    return status;
  }

  async retryPending(): Promise<number> {
    return this.#triggerRetryPass(true);
  }

  #triggerRetryPass(includeFailedObligations: boolean): Promise<number> {
    if (this.#closed) return Promise.resolve(0);
    if (this.#retryInFlight) return this.#retryInFlight;
    const run = this.#runRetryPass(includeFailedObligations).finally(() => {
      if (this.#retryInFlight === run) this.#retryInFlight = undefined;
    });
    this.#retryInFlight = run;
    return run;
  }

  async #runRetryPass(includeFailedObligations: boolean): Promise<number> {
    const obligationStates: readonly AfterCommitObligationState[] = includeFailedObligations
      ? ["pending", "failed"]
      : ["pending"];
    const pageSize = DEFAULT_AFTER_COMMIT_OBLIGATION_PAGE_SIZE;
    let completed = 0;
    let hadFailure = false;
    const handledMessages = new Set<string>();
    let cursor: AfterCommitObligationCursor | undefined;

    for (;;) {
      if (this.#closed) return completed;
      let page: AfterCommitObligationRecord[];
      try {
        page = await listAfterCommitObligations(this.db, {
          states: obligationStates,
          kind: "message.accepted",
          limit: pageSize,
          after: cursor,
        });
      } catch (error) {
        this.#recordFailure(error, "hook_receipt_error", "retry.obligations");
        this.#scheduleRetry();
        return completed;
      }
      if (page.length === 0) break;

      for (const obligation of page) {
        if (this.#closed) return completed;
        if (obligation.messageId) handledMessages.add(obligation.messageId);
        try {
          const result = await this.accept(obligation.event);
          if (result === "completed") completed += 1;
          else if (result === "pending") hadFailure = true;
        } catch {
          // accept() already recorded diagnostics and scheduled retry as appropriate.
          hadFailure = true;
        }
      }

      const last = page[page.length - 1]!;
      if (
        cursor
        && (last.createdAt < cursor.createdAt
          || (last.createdAt === cursor.createdAt
            && (last.seq < cursor.seq
              || (last.seq === cursor.seq && last.eventId <= cursor.eventId))))
      ) {
        break;
      }
      cursor = {
        createdAt: last.createdAt,
        seq: last.seq,
        eventId: last.eventId,
      };
    }

    let receiptCursor: HookReceiptCursor | undefined;
    for (;;) {
      if (this.#closed) return completed;
      let page: HookReceiptRecord[];
      try {
        page = await this.#audit.listPendingReceiptsPage({
          limit: DEFAULT_PENDING_RECEIPT_PAGE_SIZE,
          after: receiptCursor,
        });
      } catch (error) {
        this.#recordFailure(error, "hook_receipt_error");
        this.#scheduleRetry();
        return completed;
      }
      if (page.length === 0) break;

      for (const receipt of page) {
        if (this.#closed) return completed;
        if (handledMessages.has(receipt.messageId)) continue;
        try {
          const result = await this.#exclusive(receipt.messageId, () => this.#process(receipt.messageId));
          if (result === "completed") completed += 1;
          else if (result === "pending") hadFailure = true;
        } catch (error) {
          hadFailure = true;
          this.#recordFailure(error, "hook_receipt_error");
        }
      }

      const lastReceipt = page[page.length - 1]!;
      if (
        receiptCursor
        && (lastReceipt.claimedAt < receiptCursor.claimedAt
          || (lastReceipt.claimedAt === receiptCursor.claimedAt
            && lastReceipt.messageId <= receiptCursor.messageId))
      ) {
        break;
      }
      receiptCursor = {
        claimedAt: lastReceipt.claimedAt,
        messageId: lastReceipt.messageId,
      };
    }
    if (this.#closed) return completed;
    try {
      const [remainingPendingCount, abandonedCount, remainingPendingObligations, remainingFailedObligations] =
        await Promise.all([
          this.#audit.pendingReceiptCount(),
          this.#audit.abandonedReceiptCount(),
          countAfterCommitObligations(this.db, {
            states: ["pending"],
            kind: "message.accepted",
          }),
          countAfterCommitObligations(this.db, {
            states: ["failed"],
            kind: "message.accepted",
          }),
        ]);
      const totalUnsettled =
        remainingPendingCount + remainingPendingObligations + remainingFailedObligations;
      this.#state.pendingCount = totalUnsettled;
      this.#state.abandonedCount = abandonedCount;
      if (totalUnsettled === 0 && !hadFailure) {
        this.#clearDegraded();
      } else if (totalUnsettled > 0) {
        if (this.#state.status !== "degraded") {
          this.#state.status = "degraded";
          this.#state.lastError ??= "hook_receipt_error";
          this.#state.since ??= this.#now();
          this.#state.consecutiveFailures = Math.max(1, this.#state.consecutiveFailures);
        }
        if (remainingPendingCount > 0 || remainingPendingObligations > 0) {
          this.#scheduleRetry();
        }
      }
    } catch (error) {
      this.#recordFailure(error, "hook_receipt_error");
      this.#scheduleRetry();
    }
    return completed;
  }

  async settled(): Promise<void> {
    if (this.#hotCacheConsumer) {
      await this.#hotCacheConsumer.drain().catch(() => undefined);
    }
    while (
      this.#admitted.size > 0
      || this.#running.size > 0
      || this.#retryInFlight !== undefined
    ) {
      await Promise.allSettled([
        ...this.#admitted,
        ...this.#running.values(),
        ...(this.#retryInFlight ? [this.#retryInFlight] : []),
      ]);
    }
  }

  async close(): Promise<void> {
    this.#closed = true;
    if (this.#retryTimer) {
      clearTimeout(this.#retryTimer);
      this.#retryTimer = undefined;
    }
    if (this.#hotCacheConsumer) {
      await this.#hotCacheConsumer.stop().catch(() => undefined);
      this.#hotCacheConsumer = undefined;
    }
    await this.settled();
    liveMergeOwners.delete(this.#ownerId);
    this.#mergeProgress.clear();
  }

  async #process(messageId: string): Promise<AfterReceiptStatus> {
    if (this.#closed) return "pending";
    const receipt = await this.#audit.receipt(messageId);
    if (!receipt) {
      this.#mergeProgress.delete(messageId);
      return "ignored";
    }
    if (receipt.state === "completed") {
      this.#mergeProgress.delete(messageId);
      return "completed";
    }
    if (receipt.state === "abandoned") {
      this.#mergeProgress.delete(messageId);
      return "abandoned";
    }
    if (receipt.state === "merge_pending") return this.#mergeDaemon(receipt);

    const evaluation = await this.#audit.evaluation(messageId, "after_receipt");
    if (!evaluation) {
      await this.#safeFailReceipt(messageId, "after_receipt evaluation is missing");
      this.#recordFailure(new Error("after_receipt evaluation is missing"), "hook_receipt_error");
      return "pending";
    }
    await this.#audit.startReceiptAttempt(messageId);
    const existingExecutedBy = metadataExecutions(evaluation.originalMessage.metadata ?? {});
    let outcome: HookAfterReceiptResult;
    try {
      outcome = await this.options.execute({
        invocationId: receipt.invocationId,
        message: evaluation.originalMessage,
        receipt: { messageId },
        executedBy: existingExecutedBy,
      });
      if (outcome.invocationId !== receipt.invocationId) {
        throw new Error("after_receipt result invocationId does not match the request");
      }
    } catch (error) {
      const message = errorMessage(error);
      this.#recordFailure(error, "hook_receipt_error");
      await this.#safeFailReceipt(messageId, message);
      return "pending";
    }

    const patch = outcome.metadata ?? {};
    const executedBy = uniqueExecutions(outcome.executedBy ?? []);
    try {
      await this.#completeGatewayMetadata(
        messageId,
        patch,
        executedBy,
        evaluation.originalMessage.metadata,
      );
    } catch (error) {
      this.#recordFailure(error, "hook_receipt_error");
      await this.#safeFailReceipt(messageId, errorMessage(error));
      return "pending";
    }
    const completed = await this.#audit.receipt(messageId);
    return completed ? this.#mergeDaemon(completed) : "pending";
  }

  async #completeGatewayMetadata(
    messageId: string,
    hookPatch: Record<string, unknown>,
    executedBy: readonly HookExecutedBy[],
    fallbackMetadata?: Record<string, unknown>,
  ): Promise<void> {
    // Read canonical thread metadata from Core's declared read-only view when present;
    // for non-thread scopes (DM/topic, which are outside core_shared_thread_messages_v1),
    // fall back to the authoritative metadata captured on message.accepted. Never SQL-write
    // Core tables directly (daemon RPC `hook.metadata.merge` is the sole authoritative writer).
    const rows = await this.db.execute({
      sql: "SELECT metadata_json FROM core_shared_thread_messages_v1 WHERE message_id = ? LIMIT 1",
      args: [messageId],
    });
    const base = rows.rows[0]
      ? parseObject(rows.rows[0].metadata_json)
      : isPlainObject(fallbackMetadata)
        ? fallbackMetadata
        : {};
    const daemonPatch = withExecutions(structuredClone(hookPatch), executedBy, base);
    await this.#audit.completeReceipt(messageId, this.#now(), daemonPatch, executedBy);
  }

  async #mergeDaemon(receipt: HookReceiptRecord): Promise<AfterReceiptStatus> {
    if (!receipt.metadataPatch) {
      await this.#safeFailReceipt(receipt.messageId, "after_receipt metadata patch is missing");
      this.#recordFailure(new Error("after_receipt metadata patch is missing"), "hook_merge_error");
      return "pending";
    }

    const progress = this.#mergeProgress.get(receipt.messageId);
    const priorMergeAttempts = Math.max(receipt.mergeAttempts, progress?.mergeAttempts ?? 0);

    // If a prior merge RPC already succeeded and only the durable ack failed with transient
    // storage contention, finish durable ack without making another daemon RPC.
    if (progress?.pendingAckedAt !== undefined) {
      const persisted = await this.#safeAcknowledgeReceiptMerge(
        receipt.messageId,
        progress.pendingAckedAt,
        priorMergeAttempts,
      );
      if (!persisted) return "pending";
      this.#mergeProgress.delete(receipt.messageId);
      return "completed";
    }

    // Strict RPC cap invariant: if this receipt already hit terminal abandon or exhausted its
    // durable merge budget, NEVER invoke mergeDaemon again. Before abandoning, check the durable
    // in-flight merge lease: if a live dispatcher (even on a distinct DB handle) holds an active
    // lease for this messageId, join its completion promise (event-driven, zero polling) instead
    // of abandoning underneath its in-flight RPC.
    if (progress?.pendingAbandonReason !== undefined || priorMergeAttempts >= this.#maxMergeAttempts) {
      const existingLease = await this.#inspectActiveMergeLease(receipt.messageId);
      if (existingLease.active) {
        if (existingLease.joinPromise) {
          return await existingLease.joinPromise;
        }
        return "pending";
      }
      const reason =
        progress?.pendingAbandonReason
        ?? `merge_retry_exhausted: hook_merge_error (attempts=${priorMergeAttempts})`;
      this.#setMergeProgress(receipt.messageId, {
        mergeAttempts: priorMergeAttempts,
        pendingAbandonReason: reason,
      });
      const persisted = await this.#safeAbandonReceiptMerge(
        receipt.messageId,
        reason,
        priorMergeAttempts,
      );
      if (!persisted) return "pending";
      this.#mergeProgress.delete(receipt.messageId);
      process.stderr.write(
        `[gateway:hooks:receipt] abandoned merge after ${priorMergeAttempts} attempts: ${formatErrorForLog(
          new Error(reason),
          {
            component: "hooks.receipt",
            operation: "merge.abandon_deferred",
            entityId: receipt.messageId,
            fallbackClass: "hook_merge_error",
          },
        )}\n`,
      );
      return "abandoned";
    }

    // Register in-flight promise BEFORE claiming the durable lease so any same-process
    // handle inspecting gateway_hook_receipt_merge_inflight sees a live joinPromise immediately
    // with zero microtask gap.
    let resolveInFlight!: (status: AfterReceiptStatus) => void;
    const inFlightPromise = new Promise<AfterReceiptStatus>((resolve) => {
      resolveInFlight = resolve;
    });
    this.#inFlightMerges.set(receipt.messageId, inFlightPromise);

    // Claim durable in-flight merge lease BEFORE incrementing merge_attempts so there is zero
    // window where a staggered dispatcher can observe merge_attempts >= maxMergeAttempts without
    // seeing our live lease.
    const leaseClaimed = await this.#tryClaimMergeLease(receipt.messageId);
    if (!leaseClaimed) {
      if (this.#inFlightMerges.get(receipt.messageId) === inFlightPromise) {
        this.#inFlightMerges.delete(receipt.messageId);
      }
      resolveInFlight("pending");
      const contender = await this.#inspectActiveMergeLease(receipt.messageId);
      if (contender.active && contender.joinPromise) {
        return await contender.joinPromise;
      }
      return "pending";
    }

    let outcome: AfterReceiptStatus = "pending";
    try {
      outcome = await this.#executeLeasedMerge(receipt);
      return outcome;
    } finally {
      await this.#releaseMergeLease(receipt.messageId);
      if (this.#inFlightMerges.get(receipt.messageId) === inFlightPromise) {
        this.#inFlightMerges.delete(receipt.messageId);
      }
      resolveInFlight(outcome);
    }
  }

  async #executeLeasedMerge(receipt: HookReceiptRecord): Promise<AfterReceiptStatus> {
    // Durable pre-dispatch budget reservation: increment merge_attempts in SQLite BEFORE
    // issuing the native merge RPC so the budget survives post-response checkpoint failures
    // AND clean processor replacements. If reservation cannot persist (e.g. SQLITE_BUSY),
    // NEVER issue an unaccounted RPC.
    const reservation = await this.#safeReserveReceiptMergeAttempt(
      receipt.messageId,
      this.#maxMergeAttempts,
    );
    if (!reservation) return "pending";
    if (!reservation.admitted) {
      if (reservation.state === "completed") {
        this.#mergeProgress.delete(receipt.messageId);
        return "completed";
      }
      if (reservation.state === "abandoned") {
        this.#mergeProgress.delete(receipt.messageId);
        return "abandoned";
      }
      if (
        reservation.state === "merge_pending"
        && reservation.mergeAttempts >= this.#maxMergeAttempts
      ) {
        return "pending";
      }
      return "pending";
    }

    const nextMergeAttempts = reservation.mergeAttempts;

    try {
      await this.options.mergeDaemon({
        messageId: receipt.messageId,
        invocationId: receipt.invocationId,
        metadata: receipt.metadataPatch!,
      });
    } catch (error) {
      if (isTerminalMessageNotFoundError(error, receipt.messageId)) {
        const reason = `message_not_found: message:${safeReasonId(receipt.messageId)}`;
        this.#setMergeProgress(receipt.messageId, {
          mergeAttempts: nextMergeAttempts,
          pendingAbandonReason: reason,
        });
        const persisted = await this.#safeAbandonReceiptMerge(
          receipt.messageId,
          reason,
          nextMergeAttempts,
        );
        if (!persisted) return "pending";
        this.#mergeProgress.delete(receipt.messageId);
        process.stderr.write(
          `[gateway:hooks:receipt] abandoned permanent not-found merge: ${formatErrorForLog(error, {
            component: "hooks.receipt",
            operation: "merge.abandon_not_found",
            entityId: receipt.messageId,
            fallbackClass: "hook_merge_error",
          })}\n`,
        );
        return "abandoned";
      }
      if (nextMergeAttempts >= this.#maxMergeAttempts) {
        const errorClass = sanitizeStatusErrorClass(error, "hook_merge_error");
        const reason = `merge_retry_exhausted: ${errorClass} (attempts=${nextMergeAttempts})`;
        this.#setMergeProgress(receipt.messageId, {
          mergeAttempts: nextMergeAttempts,
          pendingAbandonReason: reason,
        });
        const persisted = await this.#safeAbandonReceiptMerge(
          receipt.messageId,
          reason,
          nextMergeAttempts,
        );
        if (!persisted) return "pending";
        this.#mergeProgress.delete(receipt.messageId);
        process.stderr.write(
          `[gateway:hooks:receipt] abandoned merge after ${nextMergeAttempts} attempts: ${formatErrorForLog(error, {
            component: "hooks.receipt",
            operation: "merge.abandon_exhausted",
            entityId: receipt.messageId,
            fallbackClass: "hook_merge_error",
          })}\n`,
        );
        return "abandoned";
      }
      this.#recordFailure(error, "hook_merge_error", "merge", receipt.messageId);
      await this.#safeFailReceiptMerge(receipt.messageId, errorMessage(error), nextMergeAttempts);
      return "pending";
    }

    const ackedAt = this.#now();
    const persisted = await this.#safeAcknowledgeReceiptMerge(
      receipt.messageId,
      ackedAt,
      nextMergeAttempts,
    );
    if (!persisted) {
      this.#setMergeProgress(receipt.messageId, {
        mergeAttempts: nextMergeAttempts,
        pendingAckedAt: ackedAt,
      });
      return "pending";
    }
    this.#mergeProgress.delete(receipt.messageId);
    return "completed";
  }

  #setMergeProgress(messageId: string, progress: MergeProgress): void {
    if (!this.#mergeProgress.has(messageId) && this.#mergeProgress.size >= this.#maxMergeProgressEntries) {
      for (const [key, entry] of this.#mergeProgress) {
        if (entry.pendingAbandonReason === undefined && entry.pendingAckedAt === undefined) {
          this.#mergeProgress.delete(key);
          break;
        }
      }
      // NEVER evict an entry that is the sole owner of an unpersisted successful-merge ACK
      // or pending terminal abandon transition; it is cleared once SQLite persists it.
    }
    this.#mergeProgress.set(messageId, progress);
  }

  async #ensureInflightTable(): Promise<boolean> {
    if (this.#inflightTableReady) return true;
    if (isPluginDbClientAdapter(this.db)) {
      // `gateway_hook_receipt_merge_inflight` is provisioned during boot migration
      // (`GATEWAY_EXTENDED_DURABLE_SCHEMA_STATEMENTS`); `plugin.db.execute` forbids DDL.
      this.#inflightTableReady = true;
      return true;
    }
    try {
      await this.db.execute(
        `CREATE TABLE IF NOT EXISTS gateway_hook_receipt_merge_inflight (
           message_id TEXT PRIMARY KEY,
           owner_id TEXT NOT NULL,
           pid BIGINT NOT NULL,
           acquired_at BIGINT NOT NULL
         )`,
      );
      this.#inflightTableReady = true;
      return true;
    } catch (error) {
      this.#recordFailure(error, "hook_merge_error", "merge.lease_init");
      return false;
    }
  }

  async #inspectActiveMergeLease(
    messageId: string,
  ): Promise<{ active: boolean; joinPromise?: Promise<AfterReceiptStatus> }> {
    if (!(await this.#ensureInflightTable())) {
      // Fail safe: if we cannot read lease state (e.g. SQLITE_BUSY), treat as active so we
      // never abandon an in-flight merge under storage contention.
      return { active: true };
    }
    try {
      const res = await this.db.execute({
        sql: "SELECT owner_id, pid FROM gateway_hook_receipt_merge_inflight WHERE message_id = ? LIMIT 1",
        args: [messageId],
      });
      const row = res.rows[0];
      if (!row) return { active: false };
      const ownerId = String(row.owner_id ?? "");
      const pid = Number(row.pid ?? 0);

      if (pid === process.pid) {
        // Same-process lease: active ONLY if a DIFFERENT owner currently has a live
        // in-flight promise for this messageId. Any same-process row with no live
        // in-flight promise (including a stale row left behind by a failed DELETE from
        // this or another processor instance) is immediately reclaimable.
        if (ownerId !== this.#ownerId) {
          const localOwner = liveMergeOwners.get(ownerId);
          const joinPromise = localOwner?.inFlight.get(messageId);
          if (joinPromise) {
            return { active: true, joinPromise };
          }
        }
        await this.db.execute({
          sql: "DELETE FROM gateway_hook_receipt_merge_inflight WHERE message_id = ? AND owner_id = ?",
          args: [messageId, ownerId],
        });
        return { active: false };
      }

      // If another process on this host holds the lease and its PID is still alive, respect it.
      if (isProcessAlive(pid)) {
        return { active: true };
      }

      // Stale lease left behind by a crashed external process: reclaim cleanly for crash recovery.
      await this.db.execute({
        sql: "DELETE FROM gateway_hook_receipt_merge_inflight WHERE message_id = ? AND owner_id = ?",
        args: [messageId, ownerId],
      });
      return { active: false };
    } catch (error) {
      this.#recordFailure(error, "hook_merge_error", "merge.lease_inspect", messageId);
      return { active: true };
    }
  }

  async #tryClaimMergeLease(messageId: string): Promise<boolean> {
    if (!(await this.#ensureInflightTable())) return false;
    try {
      const res = await this.db.execute({
        sql: `INSERT INTO gateway_hook_receipt_merge_inflight (message_id, owner_id, pid, acquired_at)
              VALUES (?, ?, ?, ?)
              ON CONFLICT(message_id) DO NOTHING`,
        args: [messageId, this.#ownerId, process.pid, this.#now()],
      });
      if (Number(res.rowsAffected ?? 0) > 0) return true;
      // Check if an existing row belongs to us or a dead owner.
      const check = await this.#inspectActiveMergeLease(messageId);
      if (check.active) return false;
      const retry = await this.db.execute({
        sql: `INSERT INTO gateway_hook_receipt_merge_inflight (message_id, owner_id, pid, acquired_at)
              VALUES (?, ?, ?, ?)
              ON CONFLICT(message_id) DO NOTHING`,
        args: [messageId, this.#ownerId, process.pid, this.#now()],
      });
      return Number(retry.rowsAffected ?? 0) > 0;
    } catch (error) {
      this.#recordFailure(error, "hook_merge_error", "merge.lease_claim", messageId);
      return false;
    }
  }

  async #releaseMergeLease(messageId: string): Promise<void> {
    try {
      await this.db.execute({
        sql: "DELETE FROM gateway_hook_receipt_merge_inflight WHERE message_id = ? AND owner_id = ?",
        args: [messageId, this.#ownerId],
      });
    } catch {
      // Best-effort cleanup; dead owner leases are automatically reclaimed on recovery.
    }
  }

  async #safeReserveReceiptMergeAttempt(
    messageId: string,
    maxMergeAttempts: number,
  ): Promise<MergeAttemptReservation | null> {
    try {
      return await this.#audit.reserveReceiptMergeAttempt(messageId, maxMergeAttempts);
    } catch (error) {
      this.#recordFailure(error, "hook_merge_error", "merge.reserve", messageId);
      return null;
    }
  }

  async #safeFailReceipt(messageId: string, message: string): Promise<void> {
    try {
      await this.#audit.failReceipt(messageId, message);
    } catch (secondaryError) {
      process.stderr.write(
        `[gateway:hooks:receipt] persist receipt failure: ${formatErrorForLog(secondaryError, {
          component: "hooks.receipt",
          operation: "failReceipt",
          entityId: messageId,
          fallbackClass: "hook_receipt_error",
        })}\n`,
      );
    }
  }

  async #safeFailReceiptMerge(
    messageId: string,
    message: string,
    mergeAttempts?: number,
  ): Promise<void> {
    try {
      await this.#audit.failReceiptMerge(messageId, message, mergeAttempts);
    } catch (secondaryError) {
      process.stderr.write(
        `[gateway:hooks:receipt] persist merge failure: ${formatErrorForLog(secondaryError, {
          component: "hooks.receipt",
          operation: "failReceiptMerge",
          entityId: messageId,
          fallbackClass: "hook_merge_error",
        })}\n`,
      );
    }
  }

  async #safeAbandonReceiptMerge(
    messageId: string,
    reason: string,
    mergeAttempts: number,
  ): Promise<boolean> {
    try {
      await this.#audit.abandonReceiptMerge(messageId, reason, mergeAttempts);
      return true;
    } catch (secondaryError) {
      this.#recordFailure(secondaryError, "hook_merge_error", "abandonReceiptMerge", messageId);
      return false;
    }
  }

  async #safeSettleAfterCommitObligation(messageId: string): Promise<void> {
    try {
      await settleAfterCommitObligationByMessageId(this.db, messageId);
    } catch (secondaryError) {
      process.stderr.write(
        `[gateway:hooks:receipt] settle projection obligation: ${formatErrorForLog(secondaryError, {
          component: "hooks.receipt",
          operation: "settleObligation",
          entityId: messageId,
          fallbackClass: "hook_receipt_error",
        })}\n`,
      );
    }
  }

  async #safeAcknowledgeReceiptMerge(
    messageId: string,
    acknowledgedAt: number,
    mergeAttempts: number,
  ): Promise<boolean> {
    try {
      await this.#audit.acknowledgeReceiptMerge(messageId, acknowledgedAt, mergeAttempts);
      return true;
    } catch (secondaryError) {
      this.#recordFailure(secondaryError, "hook_merge_error", "acknowledgeReceiptMerge", messageId);
      return false;
    }
  }

  #recordFailure(
    error: unknown,
    fallback: SafeStatusErrorClass,
    operation = "process",
    entityId?: string,
  ): void {
    const shortClass = sanitizeStatusErrorClass(error, fallback);
    this.#state.status = "degraded";
    this.#state.lastError = shortClass;
    this.#state.since ??= this.#now();
    this.#state.consecutiveFailures += 1;
    process.stderr.write(
      `[gateway:hooks:receipt] degraded (attempt ${this.#state.consecutiveFailures}): ${formatErrorForLog(error, {
        component: "hooks.receipt",
        operation,
        ...(entityId ? { entityId } : {}),
        fallbackClass: fallback,
      })}\n`,
    );
  }

  #clearDegraded(): void {
    this.#state.status = "ok";
    this.#state.lastError = null;
    this.#state.since = null;
    this.#state.consecutiveFailures = 0;
    this.#state.pendingCount = 0;
    if (this.#retryTimer) {
      clearTimeout(this.#retryTimer);
      this.#retryTimer = undefined;
    }
  }

  async #refreshCounts(minPending: number): Promise<void> {
    try {
      const [pendingCount, abandonedCount] = await Promise.all([
        this.#audit.pendingReceiptCount(),
        this.#audit.abandonedReceiptCount(),
      ]);
      this.#state.pendingCount = Math.max(minPending, pendingCount);
      this.#state.abandonedCount = abandonedCount;
    } catch {
      this.#state.pendingCount = Math.max(minPending, this.#state.pendingCount);
    }
  }

  async #refreshAfterTerminal(abandoned: boolean): Promise<void> {
    if (!abandoned && this.#state.status === "ok" && this.#state.pendingCount === 0) return;
    try {
      const [pendingCount, abandonedCount, pendingObligations, failedObligations] = await Promise.all([
        this.#audit.pendingReceiptCount(),
        this.#audit.abandonedReceiptCount(),
        countAfterCommitObligations(this.db, {
          states: ["pending"],
          kind: "message.accepted",
        }),
        countAfterCommitObligations(this.db, {
          states: ["failed"],
          kind: "message.accepted",
        }),
      ]);
      const totalUnsettled = pendingCount + pendingObligations + failedObligations;
      this.#state.pendingCount = totalUnsettled;
      this.#state.abandonedCount = abandonedCount;
      if (totalUnsettled === 0) this.#clearDegraded();
    } catch {
      // Leave current state intact; next retry pass will refresh.
    }
  }

  #scheduleRetry(): void {
    if (this.#closed || this.#retryTimer) return;
    const exponent = Math.min(Math.max(0, this.#state.consecutiveFailures - 1), 20);
    const delay = Math.min(
      this.#retryInitialDelayMs * (2 ** exponent),
      this.#retryMaxDelayMs,
    );
    this.#retryTimer = setTimeout(() => {
      this.#retryTimer = undefined;
      if (this.#closed || (this.db as { closed?: boolean }).closed) return;
      void this.#triggerRetryPass(false).catch((error) => {
        this.#recordFailure(error, "hook_receipt_error");
        this.#scheduleRetry();
      });
    }, delay);
    this.#retryTimer.unref?.();
  }

  #exclusive(messageId: string, run: () => Promise<AfterReceiptStatus>): Promise<AfterReceiptStatus> {
    const existingLocal = this.#running.get(messageId);
    if (existingLocal) return existingLocal;
    const sharedRunning = getSharedRunningMap(this.db);
    const existingShared = sharedRunning.get(messageId);
    if (existingShared) {
      const joined = existingShared.finally(() => {
        if (this.#running.get(messageId) === joined) {
          this.#running.delete(messageId);
        }
      });
      this.#running.set(messageId, joined);
      return joined;
    }
    const active = run().finally(() => {
      if (this.#running.get(messageId) === active) {
        this.#running.delete(messageId);
      }
      if (sharedRunning.get(messageId) === active) {
        sharedRunning.delete(messageId);
      }
    });
    this.#running.set(messageId, active);
    sharedRunning.set(messageId, active);
    return active;
  }
}

function isNonHookableNotificationEvent(event: CanonicalProjectionEvent): boolean {
  return isPlainObject(event.payload) && event.payload.scope === "notification";
}

function receiptInvocationId(eventId: string, messageId: string): string {
  return `hr_${createHash("sha256").update(`${eventId}\0${messageId}`).digest("hex")}`;
}

function projectionMessage(payload: unknown): HookMessage {
  const value = isPlainObject(payload) ? payload : {};
  const provenance = isPlainObject(value.provenance) ? value.provenance : {};
  const scope = requiredString(value, "scope");
  return {
    sender: {
      ...(typeof value.fromAgentId === "string" ? { agentId: value.fromAgentId } : {}),
      name: requiredString(value, "fromName"),
    },
    target: projectionTarget(scope, value, provenance),
    body: requiredString(value, "body"),
    ...(typeof value.summary === "string" ? { summary: value.summary } : {}),
    mention: Array.isArray(value.mention)
      ? value.mention.filter((entry): entry is string => typeof entry === "string")
      : [],
    metadata: parseObject(value.metadata),
    ...(Array.isArray(value.answers) && value.answers.length > 0
      ? { answers: value.answers.filter((entry): entry is string => typeof entry === "string") }
      : {}),
  };
}

function projectionTarget(
  scope: string,
  value: Record<string, unknown>,
  provenance: Record<string, unknown>,
): SendTarget {
  if (scope === "dm") {
    return {
      verb: "dm",
      ...(typeof value.toName === "string" ? { name: value.toName } : {}),
      ...(typeof value.toAgentId === "string" ? { agentId: value.toAgentId } : {}),
    };
  }
  if (scope === "thread") {
    return { verb: "post", thread: firstString(value.threadName, provenance.thread, value.threadId) };
  }
  if (scope === "topic") {
    return { verb: "publish", topic: firstString(value.topic, provenance.topic) };
  }
  throw new Error(`unsupported accepted-message scope ${scope}`);
}

function withExecutions(
  metadata: Record<string, unknown>,
  additions: readonly HookExecutedBy[],
  provenanceBase: Record<string, unknown> = metadata,
): Record<string, unknown> {
  if (additions.length === 0) return metadata;
  const existing = metadataExecutions(provenanceBase);
  const executedBy = uniqueExecutions([...existing, ...additions]);
  const nexus = isPlainObject(metadata._nexus) ? structuredClone(metadata._nexus) : {};
  const hooks = isPlainObject(nexus.hooks) ? nexus.hooks : {};
  hooks.executedBy = executedBy;
  nexus.hooks = hooks;
  metadata._nexus = nexus;
  return metadata;
}

function metadataExecutions(metadata: Record<string, unknown>): HookExecutedBy[] {
  const nexus = isPlainObject(metadata._nexus) ? metadata._nexus : {};
  const hooks = isPlainObject(nexus.hooks) ? nexus.hooks : {};
  return Array.isArray(hooks.executedBy)
    ? hooks.executedBy.filter(isHookExecution)
    : [];
}

function uniqueExecutions(values: readonly HookExecutedBy[]): HookExecutedBy[] {
  const seen = new Set<string>();
  return values.filter((value) => {
    if (seen.has(value.invocationId)) return false;
    seen.add(value.invocationId);
    return true;
  });
}

function isHookExecution(value: unknown): value is HookExecutedBy {
  return isPlainObject(value) && typeof value.invocationId === "string";
}

function parseObject(value: unknown): Record<string, unknown> {
  if (typeof value === "string") {
    try {
      const parsed = JSON.parse(value);
      return isPlainObject(parsed) ? parsed : {};
    } catch {
      return {};
    }
  }
  return isPlainObject(value) ? structuredClone(value) : {};
}

function requiredString(value: unknown, key: string): string {
  if (!isPlainObject(value) || typeof value[key] !== "string" || value[key].length === 0) {
    throw new Error(`accepted message requires ${key}`);
  }
  return value[key];
}

function firstString(...values: unknown[]): string {
  const value = values.find((entry) => typeof entry === "string" && entry.length > 0);
  if (typeof value !== "string") throw new Error("accepted message target is missing");
  return value;
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

/**
 * Match ONLY the daemon's exact terminal missing-message error for this receipt's
 * messageId (`NexusError::NotFound("message:<id>")`, RPC code -32003). Generic
 * "not found", mismatched message IDs, wrong RPC/SQLite/POSIX codes, and transport
 * errors stay transient.
 */
function isTerminalMessageNotFoundError(error: unknown, messageId: string): boolean {
  if (!messageId) return false;
  if (error && typeof error === "object") {
    const code = (error as { code?: unknown }).code;
    if (code !== undefined && code !== DAEMON_RPC_NOT_FOUND_CODE) {
      return false;
    }
  }
  const message = errorMessage(error).trim();
  const prefix = "not found:";
  if (!message.toLowerCase().startsWith(prefix)) return false;
  return message.slice(prefix.length).trim() === `message:${messageId}`;
}

function safeReasonId(value: string): string {
  return value.replace(/[^A-Za-z0-9_.:/-]/g, "").slice(0, 96);
}
