import type {
  Client,
  InArgs,
  InStatement,
  Replicated,
  ResultSet,
  Transaction,
  TransactionMode,
} from "@libsql/client";

import {
  sharedDaemonPushConnector,
  type DaemonPushConnection,
} from "../agui/daemonPushRelay.mjs";
import {
  AsyncSerialGate,
  getGatewayStore,
  isSerializedGatewayClient,
  readSqliteStorageMetrics,
  runIncrementalVacuumBatch,
  type SqliteAutoVacuumMode,
} from "../store/client";
import {
  gatewayDurableRetentionConfig,
  gatewayProjectionRetentionConfig,
  validateBoundedTimerDelayMs,
  type GatewayProjectionRetentionConfig,
} from "../store/config";
import { gatewayChangeBus, type GatewayChangeBus } from "../store/changeBus";
import { canonicalMemberByTarget, hasRuntimeAccountLoginNameColumn } from "../read/canonical";
import { gatewayPushEvents } from "../agui/pushEventsBus.mjs";
import { listProjectedRemoteAgents } from "../peer/store";
import {
  gatewayNowStore,
  isClassAProjectionKind,
  notifyDurableEventCommitted,
  subscribeDurableEventsCommitted,
  type DurableEventCommittedListener,
  type GatewayNowStore,
} from "../now/index";
import {
  durableTopicForKind,
  getDurableEventsStats,
  pruneDurableEventsBatch,
} from "../store/repos/durableEvents";
import {
  acquireLegacyConsumerOwnership,
  type LegacyConsumerOwnerLease,
} from "../store/legacyConsumerFence";
import {
  getProjectionEventsMetrics,
  pruneProjectionEventsBatch,
  type PruneScanCursor,
} from "../store/repos/events";
import { getPluginDbAdapterMetadata } from "../store/pluginDbClientAdapter";
import {
  formatErrorForLog,
  sanitizeStatusErrorClass,
  type SafeStatusErrorClass,
} from "../store/storageErrors";
import { emitGatewayLog } from "../logging/nexusLogsDb";
import {
  GatewayProjectionConsumer,
  type DurableObligationSummary,
  type ProjectionFrame,
  type ProjectionSkippedFailure,
} from "./consumer";
import {
  PROJECTION_RAW_CLIENT,
  readDurableProjectionCursor,
  type CanonicalProjectionEvent,
} from "./apply";
import { bindGatewayStreamDb, getSharedGatewayStreamDb } from "../store/streamDb";
import {
  HotCacheConsumerRunner,
  type HotCacheStore,
} from "../recording/hotCacheSqlite";
import { getGatewayHotCache } from "../recording/hotCacheRuntime";
import {
  fetchDaemonDurableAgentIds,
  reconcileDurableAgents,
  type ReconcileDurableAgentsResult,
} from "./reconcileMembers";

const PROJECTION_HOTCACHE_LANE = "projection";

const DEFAULT_RETRY_INITIAL_DELAY_MS = 250;
const DEFAULT_RETRY_MAX_DELAY_MS = 15_000;
// Match daemonPushRelay's MAX_HELD_PROJECTION_FRAMES (1024) so a full default daemon
// replay window (batch_events = 1_000 + optional gap frame) never overflows pendingFrames
// and triggers a resync teardown loop (T-1265).
const DEFAULT_MAX_PENDING_FRAMES = 1024;
const DEFAULT_RECONCILE_INTERVAL_MS = 60_000;
const DAEMON_ENDPOINT_RETRY_MS = 250;
const DEFAULT_STARTUP_PRUNE_DELAY_MS = 5_000;
const DEFAULT_VACUUM_MIN_FREELIST_PAGES = 64;
const AUTO_VACUUM_SAFE_THRESHOLD_BYTES = 64 * 1024 * 1024;

const RUNTIME_SNAPSHOT_EVENT_KINDS: ReadonlySet<CanonicalProjectionEvent["kind"]> = new Set([
  "identity.upserted",
  "identity.removed",
  "runtime.upserted",
  "runtime.stopped",
  "presence.changed",
  "runtime.subagents.changed",
  "runtime.supervision.changed",
]);

const FLEET_ROSTER_EVENT_KINDS: ReadonlySet<CanonicalProjectionEvent["kind"]> = new Set([
  "identity.upserted",
  "identity.removed",
  "runtime.upserted",
  "runtime.stopped",
  "presence.changed",
]);

export interface GatewayStorageDiagnostics {
  dbBytes: number;
  walBytes?: number | null;
  freelistBytes: number;
  autoVacuum: SqliteAutoVacuumMode;
  reclaimNeedsVacuum: boolean;
}

export interface GatewayRetentionDiagnostics {
  oldestEventAt: number | null;
  retentionDays: number;
  maxRows: number;
  maxBytes: number;
  lastPrunedAt: number | null;
  prunedRowsTotal: number;
  reclaimedPagesTotal: number;
  lastPruneError: string | null;
}

export interface GatewayProjectionStorageStatus {
  storage: GatewayStorageDiagnostics;
  retention: GatewayRetentionDiagnostics;
}

export interface GatewayProjectionStatus {
  status: "ok" | "degraded";
  lastError: string | null;
  since: number | null;
  throughSeq: number | null;
  daemonEpoch: string | null;
  consecutiveFailures: number;
}

export interface GatewayProjectionDiagnostics {
  skippedAfterCommit: number;
  skippedAck: number;
  skippedFrames: number;
  pendingAfterCommit: number;
  lastSkipped: ProjectionSkippedFailure | null;
}

export interface GatewayProjectionConnection {
  ready: Promise<void>;
  readonly rawEventQueueSupported?: boolean;
  subscribeProjections(handlers: {
    onFrame: (frame: ProjectionFrame | Record<string, unknown>) => void;
    onError: (error: unknown) => void;
  }): () => void;
  subscribeRawLive?(handlers: {
    onFrame: (frame: Record<string, unknown>) => void;
    onError?: (error: unknown) => void;
  }): () => void;
  ackProjection(ack: { daemonEpoch: string; throughSeq: number }): Promise<unknown> | unknown;
  /** Optional hook to trigger a daemon reconnect/replay from the last acknowledged cursor. */
  resyncProjections?(): void;
  close(): void;
}

export {
  notifyDurableEventCommitted,
  subscribeDurableEventsCommitted,
  type DurableEventCommittedListener,
};

export interface GatewayProjectionServiceOptions {
  afterReceipt?: (
    event: CanonicalProjectionEvent,
    meta?: { obligationRecorded?: boolean },
  ) => Promise<unknown>;
  /**
   * Optional predicate returning whether any `after_receipt` hook is currently enabled.
   * When `false`, `message.accepted` events skip recording `gateway_after_commit_obligations`.
   */
  hasAfterReceiptHooks?: () => boolean;
  now?: () => number;
  /** Initial backoff delay in ms after a storage/transient failure. Default: 250. */
  retryInitialDelayMs?: number;
  /** Capped maximum backoff delay in ms. Default: 15000. */
  retryMaxDelayMs?: number;
  /** Bounded in-memory queue size while degraded before falling back to daemon resync. Default: 256. */
  maxPendingFrames?: number;
  /**
   * Deprecated: transient afterCommit storage failures are never dropped or ACKed away;
   * they retain an owned retry obligation until durably admitted.
   */
  maxPostCommitRetries?: number;
  /** Maximum retries for transient transport.ack errors before skipping and settling. Default: 3. */
  maxAckRetries?: number;
  /**
   * Deprecated: uncommitted valid head frames are never discarded on retry exhaustion.
   * Only proved, durably recorded poison dispositions (quarantineAndSettle) may advance past a frame.
   */
  maxFrameRetries?: number;
  /** Optional HotCacheStore for raw-first non-blocking history-projection cursor consumption. */
  hotCache?: HotCacheStore;
  /**
   * Authoritative daemon durable agent ID reader for startup and periodic member reconciliation.
   * Wired by `startGatewayProjectionService` in production; omitted in unit tests unless provided.
   */
  fetchDurableAgentIds?: () => Promise<Iterable<string>>;
  /**
   * Periodic member reconciliation interval in ms when `fetchDurableAgentIds` is configured.
   * Default: 60000. Set to 0 to run startup reconciliation only.
   */
  reconcileIntervalMs?: number;
  /** Enable automatic startup and periodic retention/vacuum maintenance. */
  enableRetention?: boolean;
  /** Retention and incremental vacuum configuration overrides. */
  retention?: Partial<GatewayProjectionRetentionConfig>;
  /** Retention configuration overrides for `durable_events` (14d / 50k rows / 64 MB). */
  durableRetention?: Partial<GatewayProjectionRetentionConfig>;
  /** Delay before initial startup retention pass in ms. Default: 5000. */
  startupPruneDelayMs?: number;
  /** Minimum freelist pages required before incremental_vacuum runs. Default: 64. */
  vacuumMinFreelistPages?: number;
  /** Gateway RAM NowStore for Class A live state and resume ring. */
  nowStore?: GatewayNowStore;
  /** Skip writing Class A status churn into `projection_events` (default true). */
  skipClassAProjectionEventLog?: boolean;
  /** Optional listener invoked after a Class B durable event commits into `durable_events`. */
  onDurableEventCommitted?: DurableEventCommittedListener;
  /** Optional explicit `processing_owner` SQLite lock path for cutover fence enforcement. */
  ownerLockPath?: string;
}

/** One projection subscription for the Gateway process, independent of browsers and requests. */
/**
 * Serialize concurrent DB work within a `GatewayProjectionService` instance
 * (live projection pump, background retention pruning, member reconciliation)
 * when the caller supplies a raw `@libsql/client` `Client` rather than the
 * already-serialized Gateway store client (`SerializedGatewayClient`).
 *
 * Raw `@libsql/client` detaches its connection on `transaction()` and lazily
 * opens a second handle with `busy_timeout = 0` for overlapping calls, which
 * immediately triggers `SQLITE_BUSY` whenever retention and live projection
 * writes overlap. Serializing FIFO at the service boundary avoids `SQLITE_BUSY`
 * while still forwarding every call through `raw` (preserving spies/mocks) and
 * skipping double-gating when `raw` is already a `SerializedGatewayClient`.
 */
function createServiceSerializedClient(raw: Client): Client {
  if (isSerializedGatewayClient(raw)) return raw;
  const gate = new AsyncSerialGate();
  return {
    execute(stmt: InStatement, args?: InArgs): Promise<ResultSet> {
      return gate.run(() =>
        typeof stmt === "string" ? raw.execute(stmt, args) : raw.execute(stmt),
      );
    },
    batch(
      stmts: Array<InStatement | [string, InArgs?]>,
      mode?: TransactionMode,
    ): Promise<Array<ResultSet>> {
      return gate.run(() => raw.batch(stmts, mode));
    },
    migrate(stmts: InStatement[]): Promise<ResultSet[]> {
      return gate.run(() => raw.migrate(stmts));
    },
    async transaction(mode?: TransactionMode): Promise<Transaction> {
      const release = await gate.acquire();
      let rawTx: Transaction;
      try {
        rawTx = await raw.transaction(mode);
      } catch (error) {
        release();
        throw error;
      }
      return {
        execute(stmt: InStatement, args?: InArgs): Promise<ResultSet> {
          return typeof stmt === "string" && args !== undefined
            ? rawTx.execute({ sql: stmt, args })
            : rawTx.execute(stmt);
        },
        batch(stmts: Array<InStatement | [string, InArgs?]>): Promise<Array<ResultSet>> {
          const normalized = stmts.map((entry): InStatement =>
            Array.isArray(entry) ? { sql: entry[0], args: entry[1] ?? [] } : entry,
          );
          return rawTx.batch(normalized);
        },
        executeMultiple(sql: string): Promise<void> {
          return rawTx.executeMultiple(sql);
        },
        async commit(): Promise<void> {
          try {
            await rawTx.commit();
          } catch (error) {
            try {
              rawTx.close();
            } catch {
              // Best-effort close before releasing the gate.
            }
            throw error;
          } finally {
            release();
          }
        },
        async rollback(): Promise<void> {
          try {
            await rawTx.rollback();
          } catch (error) {
            try {
              rawTx.close();
            } catch {
              // Best-effort close before releasing the gate.
            }
            throw error;
          } finally {
            release();
          }
        },
        close(): void {
          try {
            rawTx.close();
          } finally {
            release();
          }
        },
        get closed(): boolean {
          return rawTx.closed;
        },
      };
    },
    executeMultiple(sql: string): Promise<void> {
      return gate.run(() => raw.executeMultiple(sql));
    },
    sync(): Promise<Replicated> {
      return gate.run(() => raw.sync());
    },
    close(): void {
      raw.close();
    },
    reconnect(): void {
      raw.reconnect();
    },
    get closed(): boolean {
      return raw.closed;
    },
    get protocol(): string {
      return raw.protocol;
    },
    [PROJECTION_RAW_CLIENT]: raw,
  } as Client;
}

export class GatewayProjectionService {
  private readonly db: Client;
  private readonly ownerLockPath?: string;
  private ownerLease?: LegacyConsumerOwnerLease;
  private started?: Promise<void>;
  private unsubscribe?: () => void;
  private unsubscribeRawLive?: () => void;
  private unsubscribePeerRoster?: () => void;
  private hotCache?: HotCacheStore;
  private hotCacheConsumer?: HotCacheConsumerRunner;
  private readonly nowStore?: GatewayNowStore;
  private readonly durableRetentionConfig: GatewayProjectionRetentionConfig;
  private readonly onDurableEventCommitted?: DurableEventCommittedListener;
  private pumping?: Promise<void>;
  private retryTimer?: ReturnType<typeof setTimeout>;
  private reconcileRunning?: Promise<ReconcileDurableAgentsResult>;
  private pruneTimer?: ReturnType<typeof setTimeout>;
  private pruneRunning?: Promise<void>;
  private retentionDirty = false;
  private hasSeenBootstrap = false;
  private retentionAgeCursor: PruneScanCursor | null = null;
  private retentionExcessCursor: PruneScanCursor | null = null;
  private readonly yieldResolvers = new Set<() => void>();
  private closed = false;
  private needsResync = false;
  /** Set while a consumer-detected sequence gap awaits the daemon's replay from the last ACK. */
  private sequenceGapSince: number | null = null;
  private hasPendingDurableObligations = false;
  private startupDrainPending = false;
  private startupFailedDrainPending = false;
  private persistentAfterCommitError: SafeStatusErrorClass | null = null;
  private persistentAfterCommitSince: number | null = null;
  private unackedTailError: SafeStatusErrorClass | null = null;
  private unackedTailSince: number | null = null;
  private lastSkipped: ProjectionSkippedFailure | null = null;
  private readonly pendingFrames: ProjectionFrame[] = [];
  private readonly now: () => number;
  private readonly retryInitialDelayMs: number;
  private readonly retryMaxDelayMs: number;
  private readonly maxPendingFrames: number;
  private readonly fetchDurableAgentIds?: () => Promise<Iterable<string>>;
  private readonly reconcileIntervalMs: number;
  private readonly retentionEnabled: boolean;
  private readonly retentionConfig: GatewayProjectionRetentionConfig;
  private readonly startupPruneDelayMs: number;
  private readonly vacuumMinFreelistPages: number;
  private readonly storageMetrics: GatewayStorageDiagnostics = {
    dbBytes: 0,
    freelistBytes: 0,
    autoVacuum: "none",
    reclaimNeedsVacuum: false,
  };
  private readonly retentionMetrics: GatewayRetentionDiagnostics;
  private readonly state: GatewayProjectionStatus = {
    status: "ok",
    lastError: null,
    since: null,
    throughSeq: null,
    daemonEpoch: null,
    consecutiveFailures: 0,
  };

  constructor(
    db: Client,
    private readonly connection: GatewayProjectionConnection,
    private readonly changeBus: GatewayChangeBus = gatewayChangeBus,
    options: GatewayProjectionServiceOptions = {},
  ) {
    this.db = createServiceSerializedClient(db);
    this.ownerLockPath = options.ownerLockPath;
    this.now = options.now ?? Date.now;
    this.retryInitialDelayMs = Math.max(1, options.retryInitialDelayMs ?? DEFAULT_RETRY_INITIAL_DELAY_MS);
    this.retryMaxDelayMs = Math.max(
      this.retryInitialDelayMs,
      options.retryMaxDelayMs ?? DEFAULT_RETRY_MAX_DELAY_MS,
    );
    this.maxPendingFrames = Math.max(1, options.maxPendingFrames ?? DEFAULT_MAX_PENDING_FRAMES);
    this.hotCache = options.hotCache;
    this.nowStore = options.nowStore;
    this.onDurableEventCommitted = options.onDurableEventCommitted;
    this.fetchDurableAgentIds = options.fetchDurableAgentIds;
    this.reconcileIntervalMs = Math.max(0, options.reconcileIntervalMs ?? DEFAULT_RECONCILE_INTERVAL_MS);
    const defaultRetention = gatewayProjectionRetentionConfig();
    this.retentionConfig = {
      ...defaultRetention,
      ...options.retention,
    };
    const defaultDurableRetention = gatewayDurableRetentionConfig();
    this.durableRetentionConfig = {
      ...defaultDurableRetention,
      ...options.durableRetention,
    };
    validateBoundedTimerDelayMs(
      "retention.pruneIntervalMs",
      this.retentionConfig.pruneIntervalMs,
      { allowZero: true },
    );
    validateBoundedTimerDelayMs(
      "retention.pruneBatchYieldMs",
      this.retentionConfig.pruneBatchYieldMs,
      { allowZero: true },
    );
    this.retentionEnabled =
      options.enableRetention ??
      (options.retention !== undefined || options.startupPruneDelayMs !== undefined);
    this.startupPruneDelayMs = validateBoundedTimerDelayMs(
      "startupPruneDelayMs",
      options.startupPruneDelayMs ?? DEFAULT_STARTUP_PRUNE_DELAY_MS,
      { allowZero: true },
    );
    this.vacuumMinFreelistPages = Math.max(
      1,
      options.vacuumMinFreelistPages ?? DEFAULT_VACUUM_MIN_FREELIST_PAGES,
    );
    this.retentionMetrics = {
      oldestEventAt: null,
      retentionDays: this.retentionConfig.retentionDays,
      maxRows: this.retentionConfig.maxRows,
      maxBytes: this.retentionConfig.maxBytes,
      lastPrunedAt: null,
      prunedRowsTotal: 0,
      reclaimedPagesTotal: 0,
      lastPruneError: null,
    };
    this.consumer = new GatewayProjectionConsumer(this.db, {
      ack: (ack) => Promise.resolve(connection.ackProjection(ack)),
    }, {
      skipClassAProjectionEventLog: options.skipClassAProjectionEventLog ?? true,
      skipLegacyProjectionEventLog: () => this.connection.rawEventQueueSupported === true,
      ...(options.hasAfterReceiptHooks
        ? { shouldRecordAfterCommitObligation: () => options.hasAfterReceiptHooks!() }
        : {}),
      afterCommit: async (event, result, context) => {
        if (result !== "applied") {
          if (context.epochChanged) {
            if (isClassAProjectionKind(event.kind)) {
              this.nowStore?.applyClassAProjectionEvent(event, context);
            }
            changeBus.publish("runtime-snapshots");
          }
          return;
        }
        try {
          if (event.kind === "message.accepted") {
            await options.afterReceipt?.(event, {
              obligationRecorded: context.afterCommitObligationRecorded,
            });
          }
        } finally {
          if (isClassAProjectionKind(event.kind)) {
            this.nowStore?.applyClassAProjectionEvent(event, context);
          } else {
            await this.applyClassBToNowStoreAndNotify(event);
          }
          // Only runtime/identity state changes or cross-epoch events (which mark prior-epoch
          // runtimes stopped) invalidate runtime-snapshots. Always publish scoped reread wake-ups
          // even if afterReceipt throws so Lens/UI never starves.
          if (RUNTIME_SNAPSHOT_EVENT_KINDS.has(event.kind) || context.epochChanged) {
            changeBus.publish("runtime-snapshots");
          }
          // A pre-commit fleet wake can reread the old roster. Reconcile mounted
          // clients only after the durable canonical identity/runtime change is visible.
          if (FLEET_ROSTER_EVENT_KINDS.has(event.kind)) changeBus.publish("fleet-roster");
          if (event.kind === "identity.removed") changeBus.publish("identity-removed");
          for (const key of projectionChangeKeys(event)) changeBus.publish(key);
          this.markRetentionDirty();
          await publishProjectionPushEvents(this.db, event, this.nowStore).catch(() => undefined);
        }
      },
      now: this.now,
      maxPostCommitRetries: options.maxPostCommitRetries,
      maxAckRetries: options.maxAckRetries,
      onSkippedFailure: (failure) => {
        this.lastSkipped = failure;
      },
    });
  }

  private readonly consumer: GatewayProjectionConsumer;

  status(): GatewayProjectionStatus {
    return { ...this.state };
  }

  storageStatus(): GatewayProjectionStorageStatus {
    return {
      storage: { ...this.storageMetrics },
      retention: { ...this.retentionMetrics },
    };
  }

  diagnostics(): GatewayProjectionDiagnostics {
    const consumerDiag = this.consumer.diagnostics();
    return {
      skippedAfterCommit: consumerDiag.skippedAfterCommit,
      skippedAck: consumerDiag.skippedAck,
      skippedFrames: 0,
      pendingAfterCommit: consumerDiag.pendingAfterCommit,
      lastSkipped: this.lastSkipped ? { ...this.lastSkipped } : null,
    };
  }

  start(): Promise<void> {
    if (!this.started) {
      const pending = this.startOnce().catch((error) => {
        if (this.started === pending) this.started = undefined;
        this.ownerLease?.release();
        this.ownerLease = undefined;
        throw error;
      });
      this.started = pending;
    }
    return this.started;
  }

  private async startOnce(): Promise<void> {
    this.ownerLease = await acquireLegacyConsumerOwnership({
      db: this.db,
      ...(this.ownerLockPath ? { ownerLockPath: this.ownerLockPath } : {}),
    });
    if (this.closed) {
      this.ownerLease.release();
      this.ownerLease = undefined;
      return;
    }
    try {
      const cursor = await readDurableProjectionCursor(this.db, "daemon");
      if (cursor && this.state.daemonEpoch === null) {
        this.state.daemonEpoch = cursor.daemonEpoch;
        this.state.throughSeq = cursor.throughSeq;
      }
    } catch {
      // Initial cursor read is informational; live frames will surface storage faults truthfully.
    }
    await this.hydrateDurableObligations();
    if (this.closed) return;
    if (this.nowStore) {
      this.nowStore.setBootstrapping(true);
      await this.syncNowStoreSupportTables().catch(() => undefined);
      this.unsubscribePeerRoster = this.changeBus.subscribe("peer-roster", () => {
        if (!this.closed) {
          void listProjectedRemoteAgents(this.db)
            .then((rows) => {
              if (!this.closed) this.nowStore?.syncRemoteAgents(rows);
            })
            .catch(() => undefined);
        }
      });
    }
    if (this.closed) return;
    await this.refreshStorageMetrics().catch(() => undefined);
    if (this.closed) return;
    if (this.hotCache && !this.hotCache.isClosed) {
      this.hotCacheConsumer = new HotCacheConsumerRunner({
        store: this.hotCache,
        spec: {
          id: "history-projection",
          blocking: false,
          lanes: (laneKey) => laneKey === PROJECTION_HOTCACHE_LANE,
        },
        flushIntervalMs: 0,
        onBatch: async ({ rows }) => {
          for (const row of rows) {
            let frame: ProjectionFrame;
            try {
              frame = JSON.parse(row.payload.toString("utf8")) as ProjectionFrame;
            } catch {
              continue;
            }
            this.enqueueFrame(frame);
          }
          if (this.pumping) await this.pumping;
          if (this.pendingFrames.length > 0) {
            throw new Error(this.state.lastError ?? "projection_error");
          }
        },
      });
      await this.hotCacheConsumer.start();
    }
    this.unsubscribeRawLive = this.connection.subscribeRawLive?.({
      onFrame: (rawFrame) => {
        this.handleRawLiveSignal(rawFrame);
      },
    });
    this.unsubscribe = this.connection.subscribeProjections({
      onFrame: (frame) => {
        if (isBootstrapSnapshotFrame(frame)) {
          const isReconnect = this.hasSeenBootstrap;
          this.hasSeenBootstrap = true;
          this.nowStore?.applyBootstrapSnapshot(frame);
          this.changeBus.publish("runtime-snapshots");
          this.changeBus.publish("fleet-roster");
          this.changeBus.publish("runtimes");
          if (isReconnect && !this.closed && this.fetchDurableAgentIds) {
            void this.reconcileMembersNow();
          }
          return;
        }
        const typedFrame = frame as ProjectionFrame;
        // All sequence-numbered frames on subscribeProjections share one monotonic cursor and must
        // flow strictly FIFO through hotCache when active; bypassing hotCache for Class A numbered
        // frames lets them overtake earlier Class B frames and trigger false sequence gaps.
        // Only un-numbered raw.live signals via subscribeRawLive bypass hotCache completely.
        if (this.hotCache && !this.hotCache.isClosed) {
          const eventId =
            typedFrame.t === "projection" || typedFrame.t === "durable.event" || typedFrame.t === "raw.durable"
              ? (typedFrame.event?.eventId ?? (typedFrame as { eventId?: string }).eventId)
              : undefined;
          const seq =
            typedFrame.t === "projection" || typedFrame.t === "durable.event" || typedFrame.t === "raw.durable"
              ? (typedFrame.event?.seq ?? (typedFrame as { seq?: number }).seq)
              : undefined;
          const kind =
            typedFrame.t === "projection" || typedFrame.t === "durable.event" || typedFrame.t === "raw.durable"
              ? (typedFrame.event?.kind ?? (typedFrame as { kind?: string }).kind ?? "projection")
              : "projection.gap";
          const rawId = eventId ?? `proj_${seq ?? this.now()}`;
          this.hotCache.append({
            laneKey: PROJECTION_HOTCACHE_LANE,
            eventKind: kind,
            invocationId: rawId.replace(/[^A-Za-z0-9._:-]/g, "_").slice(0, 128),
            payload: typedFrame,
          });
          return;
        }
        this.enqueueFrame(typedFrame);
      },
      onError: (error) => {
        const diagnostic = formatErrorForLog(error, {
          component: "projection",
          operation: "transport",
          fallbackClass: "projection_error",
        });
        process.stderr.write(`[gateway:projection] transport error: ${diagnostic}\n`);
      },
    });
    await this.connection.ready;
    if (!this.closed && this.nowStore && !this.nowStore.hydrated && !this.connection.rawEventQueueSupported) {
      await this.hydrateNowStoreFromDbFallback().catch(() => undefined);
    }
    if (!this.closed && this.startupDrainPending) {
      await this.runStartupDurableDrain();
    }
    if (!this.closed && this.fetchDurableAgentIds) {
      await this.reconcileMembersNow();
    }
    if (!this.closed && this.retentionEnabled && this.retentionDirty) {
      this.scheduleRetentionPrune();
    }
  }

  private markRetentionDirty(): void {
    if (!this.retentionEnabled || this.closed) return;
    this.retentionDirty = true;
    this.scheduleRetentionPrune();
  }

  private scheduleRetentionPrune(): void {
    if (this.closed || !this.retentionEnabled || this.pruneTimer || this.pruneRunning) return;
    if (this.retentionConfig.pruneIntervalMs <= 0) return;
    this.pruneTimer = setTimeout(() => {
      this.pruneTimer = undefined;
      if (!this.closed && this.retentionDirty) {
        void this.runRetentionPass();
      }
    }, this.retentionConfig.pruneIntervalMs);
    this.pruneTimer.unref?.();
  }

  /** Run one bounded retention + incremental vacuum pass (serialized, non-blocking). */
  runRetentionPass(): Promise<void> {
    if (this.closed) return Promise.resolve();
    if (this.pruneRunning) return this.pruneRunning;
    const run = this.executeRetentionPass().finally(() => {
      if (this.pruneRunning === run) {
        this.pruneRunning = undefined;
      }
      if (!this.closed && this.retentionDirty) {
        this.scheduleRetentionPrune();
      }
    });
    this.pruneRunning = run;
    return run;
  }

  private async executeRetentionPass(): Promise<void> {
    if (this.closed) return;
    this.retentionDirty = false;
    try {
      const config = this.retentionConfig;
      const isPluginDb = Boolean(getPluginDbAdapterMetadata(this.db));
      let totalDeleted = 0;
      let totalReclaimedPages = 0;
      // Under plugin.db.* IPC (`nexus.db`), file-level SQLite PRAGMAs (page_count,
      // freelist_count, incremental_vacuum, wal_checkpoint) are Core-owned and denied by the
      // plugin SQL authorizer. Run `gateway_durable_events` row retention without issuing PRAGMAs.
      let storage = isPluginDb ? null : await readSqliteStorageMetrics(this.db);

      // If dbBytes exceeds maxBytes solely due to reclaimable freelist pages, reclaim
      // freelist pages first before deleting live events by size.
      if (
        !this.closed
        && storage
        && storage.dbBytes > config.maxBytes
        && storage.autoVacuum === "incremental"
        && storage.freelistCount >= this.vacuumMinFreelistPages
        && storage.dbBytes - storage.freelistBytes <= config.maxBytes
      ) {
        const preReclaim = await this.runVacuumBatches();
        totalReclaimedPages += preReclaim;
        storage = await readSqliteStorageMetrics(this.db);
      }

      for (let batch = 0; batch < this.durableRetentionConfig.pruneMaxBatchesPerPass; batch += 1) {
        if (this.closed) break;
        const durableCutoffMs = this.now() - this.durableRetentionConfig.retentionMs;
        const durablePrune = await pruneDurableEventsBatch(this.db, {
          cutoffMs: durableCutoffMs,
          maxRows: this.durableRetentionConfig.maxRows,
          maxBytes: this.durableRetentionConfig.maxBytes,
          batchSize: this.durableRetentionConfig.pruneBatchSize,
          now: this.now(),
        });
        totalDeleted += durablePrune.deleted;
        if (!durablePrune.hasMore) break;
        if (
          batch + 1 < this.durableRetentionConfig.pruneMaxBatchesPerPass
          && this.durableRetentionConfig.pruneBatchYieldMs > 0
        ) {
          await this.sleepYield(this.durableRetentionConfig.pruneBatchYieldMs);
        }
      }

      for (let batch = 0; batch < config.pruneMaxBatchesPerPass; batch += 1) {
        if (this.closed) return;
        const cutoffMs = this.now() - config.retentionMs;
        const forceExcessCount =
          storage && storage.dbBytes > config.maxBytes ? config.pruneBatchSize : 0;
        const {
          deleted,
          hasMore,
          nextAgeCursor,
          nextExcessCursor,
        } = await pruneProjectionEventsBatch(this.db, {
          cutoffMs,
          maxRows: config.maxRows,
          batchSize: config.pruneBatchSize,
          forceExcessCount,
          ageCursor: this.retentionAgeCursor,
          excessCursor: this.retentionExcessCursor,
        });
        this.retentionAgeCursor = hasMore ? nextAgeCursor : null;
        this.retentionExcessCursor = hasMore ? nextExcessCursor : null;
        totalDeleted += deleted;
        if (!hasMore) break;
        if (batch + 1 < config.pruneMaxBatchesPerPass && config.pruneBatchYieldMs > 0) {
          await this.sleepYield(config.pruneBatchYieldMs);
        }
        if (this.closed) return;
        if (!isPluginDb) {
          storage = await readSqliteStorageMetrics(this.db);
        }
      }

      if (!this.closed && !isPluginDb) {
        totalReclaimedPages += await this.runVacuumBatches();
      }

      if (!this.closed && !isPluginDb && (totalDeleted > 0 || totalReclaimedPages > 0)) {
        await this.db.execute("PRAGMA wal_checkpoint(PASSIVE)");
      }

      if (!this.closed) {
        await this.refreshStorageMetrics();
        this.retentionMetrics.lastPrunedAt = this.now();
        this.retentionMetrics.prunedRowsTotal += totalDeleted;
        this.retentionMetrics.reclaimedPagesTotal += totalReclaimedPages;
        this.retentionMetrics.lastPruneError = null;
      }
    } catch (error) {
      const errorClass = sanitizeStatusErrorClass(error, "projection_error");
      this.retentionMetrics.lastPruneError = errorClass;
      const diagnostic = formatErrorForLog(error, {
        component: "projection",
        operation: "retention",
        fallbackClass: "projection_error",
      });
      process.stderr.write(`[gateway:projection] retention error: ${diagnostic}\n`);
    }
  }

  private async runVacuumBatches(): Promise<number> {
    const config = this.retentionConfig;
    let storage = await readSqliteStorageMetrics(this.db);
    if (
      storage.autoVacuum !== "incremental"
      || storage.freelistCount < this.vacuumMinFreelistPages
    ) {
      return 0;
    }
    let reclaimedTotal = 0;
    for (let batch = 0; batch < config.vacuumMaxBatchesPerPass; batch += 1) {
      if (this.closed) break;
      const { ran, reclaimedPages } = await runIncrementalVacuumBatch(
        this.db,
        config.vacuumBatchPages,
      );
      reclaimedTotal += reclaimedPages;
      if (!ran || reclaimedPages === 0) break;
      storage = await readSqliteStorageMetrics(this.db);
      if (storage.freelistCount < this.vacuumMinFreelistPages) break;
      if (batch + 1 < config.vacuumMaxBatchesPerPass && config.pruneBatchYieldMs > 0) {
        await this.sleepYield(config.pruneBatchYieldMs);
      }
    }
    return reclaimedTotal;
  }

  private async refreshStorageMetrics(): Promise<void> {
    if (getPluginDbAdapterMetadata(this.db)) {
      const events = await getProjectionEventsMetrics(this.db);
      this.retentionMetrics.oldestEventAt = events.oldestOccurredAt;
      return;
    }
    const [storage, events] = await Promise.all([
      readSqliteStorageMetrics(this.db),
      getProjectionEventsMetrics(this.db),
    ]);
    this.storageMetrics.dbBytes = storage.dbBytes;
    this.storageMetrics.walBytes = storage.walBytes ?? null;
    this.storageMetrics.freelistBytes = storage.freelistBytes;
    this.storageMetrics.autoVacuum = storage.autoVacuum;
    this.storageMetrics.reclaimNeedsVacuum =
      storage.autoVacuum === "none"
      && (storage.dbBytes > AUTO_VACUUM_SAFE_THRESHOLD_BYTES || storage.freelistBytes > 0);
    this.retentionMetrics.oldestEventAt = events.oldestOccurredAt;
  }

  private sleepYield(ms: number): Promise<void> {
    if (this.closed || ms <= 0) return Promise.resolve();
    return new Promise<void>((resolve) => {
      const done = () => {
        clearTimeout(timer);
        this.yieldResolvers.delete(done);
        resolve();
      };
      const timer = setTimeout(done, ms);
      timer.unref?.();
      this.yieldResolvers.add(done);
    });
  }

  /** Reconcile projected identities against the daemon's authoritative durable agents. */
  async reconcileMembersNow(): Promise<ReconcileDurableAgentsResult> {
    if (!this.fetchDurableAgentIds || this.closed) {
      return { status: "aborted", droppedAgentIds: [] };
    }
    if (this.reconcileRunning) {
      return this.reconcileRunning;
    }
    const run = this.executeReconcileMembers().finally(() => {
      if (this.reconcileRunning === run) {
        this.reconcileRunning = undefined;
      }
    });
    this.reconcileRunning = run;
    return run;
  }

  private async executeReconcileMembers(): Promise<ReconcileDurableAgentsResult> {
    if (!this.fetchDurableAgentIds || this.closed) {
      return { status: "aborted", droppedAgentIds: [] };
    }
    const result = await reconcileDurableAgents(this.db, this.fetchDurableAgentIds, {
      now: this.now,
      shouldAbort: () => this.closed,
      onDropAgent: (agentId) => {
        this.nowStore?.removeIdentity(agentId, this.now(), true);
      },
    });
    if (!this.closed && result.status === "ok" && result.droppedAgentIds.length > 0) {
      this.changeBus.publish("runtime-snapshots");
      this.changeBus.publish("fleet-roster");
      this.changeBus.publish("identity-removed");
      this.changeBus.publish("runtimes");
      for (const agentId of result.droppedAgentIds) {
        this.changeBus.publish(`agent-runtimes:${agentId}`);
      }
    }
    return result;
  }

  private async hydrateDurableObligations(): Promise<void> {
    try {
      const summary = await this.consumer.syncDurableObligations();
      this.applyDurableSummary(summary);
      if (summary.pendingCount > 0 || summary.failedCount > 0) {
        this.startupDrainPending = true;
        if (summary.failedCount > 0) {
          this.startupFailedDrainPending = true;
        }
      }
    } catch (error) {
      // If SQLite is transiently unavailable at startup, mark degraded and ensure we still
      // attempt durable obligation recovery (including failed obligations) once storage clears.
      this.hasPendingDurableObligations = true;
      this.startupDrainPending = true;
      this.startupFailedDrainPending = true;
      this.state.status = "degraded";
      this.state.lastError = sanitizeStatusErrorClass(error, "projection_error");
      this.state.since ??= this.now();
      this.state.consecutiveFailures = Math.max(1, this.state.consecutiveFailures);
    }
  }

  private async runStartupDurableDrain(): Promise<void> {
    if (this.pumping) {
      await this.pumping;
    }
    if (this.closed || !this.startupDrainPending) return;
    this.startupDrainPending = false;
    const run = this.executeStartupDurableDrain().finally(() => {
      if (this.pumping === run) this.pumping = undefined;
      if (
        !this.closed
        && !this.retryTimer
        && (this.pendingFrames.length > 0 || this.hasPendingDurableObligations || this.startupFailedDrainPending)
      ) {
        this.kickPump();
      }
    });
    this.pumping = run;
    await run;
  }

  private async executeStartupDurableDrain(): Promise<void> {
    try {
      this.ownerLease?.assertStillAllowed();
      const summary = await this.consumer.drainDurableObligations({
        includeFailed: true,
        shouldStop: () => this.closed,
      });
      this.startupFailedDrainPending = false;
      this.applyDurableSummary(summary);
    } catch (error) {
      this.hasPendingDurableObligations = true;
      this.startupFailedDrainPending = true;
      this.enterDegradedBackoff(error, "durableAfterCommit", undefined);
    }
  }

  private applyDurableSummary(summary: DurableObligationSummary): void {
    this.hasPendingDurableObligations = summary.pendingCount > 0;
    if (summary.failedCount > 0) {
      this.persistentAfterCommitError = summary.lastFailedErrorClass ?? "projection_error";
      this.persistentAfterCommitSince ??= summary.lastFailedAt ?? this.now();
    } else {
      this.persistentAfterCommitError = null;
      this.persistentAfterCommitSince = null;
    }
    this.reconcileStatus();
  }

  private reconcileStatus(): void {
    if (this.hasPendingDurableObligations) {
      this.state.status = "degraded";
      this.state.lastError ??= "projection_error";
      this.state.since ??= this.now();
      this.state.consecutiveFailures = Math.max(1, this.state.consecutiveFailures);
    } else if (this.persistentAfterCommitError !== null) {
      this.state.status = "degraded";
      this.state.lastError = this.persistentAfterCommitError;
      this.state.since = this.persistentAfterCommitSince;
      this.state.consecutiveFailures = Math.max(1, this.state.consecutiveFailures);
    } else if (this.sequenceGapSince !== null) {
      // Frames past the cursor are waiting for a daemon replay; nothing new is projected.
      this.state.status = "degraded";
      this.state.lastError = "projection_stalled";
      this.state.since = this.sequenceGapSince;
      this.state.consecutiveFailures = Math.max(1, this.state.consecutiveFailures);
    } else if (this.unackedTailError !== null) {
      this.state.status = "degraded";
      this.state.lastError = this.unackedTailError;
      this.state.since = this.unackedTailSince;
      this.state.consecutiveFailures = Math.max(1, this.state.consecutiveFailures);
    } else if (this.state.status !== "ok" || this.state.consecutiveFailures > 0) {
      this.state.status = "ok";
      this.state.lastError = null;
      this.state.since = null;
      this.state.consecutiveFailures = 0;
    }
  }

  private enterDegradedBackoff(
    error: unknown,
    entityId: string | undefined,
    seq: number | undefined,
  ): void {
    const errorClass = sanitizeStatusErrorClass(error, "projection_error");
    this.state.status = "degraded";
    this.state.lastError = errorClass;
    this.state.since ??= this.now();
    this.state.consecutiveFailures += 1;
    const diagnostic = formatErrorForLog(error, {
      component: "projection",
      operation: "handleFrame",
      entityId,
      seq,
      fallbackClass: "projection_error",
    });
    process.stderr.write(
      `[gateway:projection] degraded (attempt ${this.state.consecutiveFailures}): ${diagnostic}\n`,
    );
    if (this.closed) return;
    const exponent = Math.min(this.state.consecutiveFailures - 1, 20);
    const delay = Math.min(
      this.retryInitialDelayMs * (2 ** exponent),
      this.retryMaxDelayMs,
    );
    this.retryTimer = setTimeout(() => {
      this.retryTimer = undefined;
      if (!this.closed) this.kickPump();
    }, delay);
    this.retryTimer.unref?.();
  }

  private enqueueFrame(frame: ProjectionFrame): void {
    if (this.closed) return;
    if (frame.t === "projection" && isQueuedExactDuplicate(this.pendingFrames, frame.event)) {
      return;
    }
    // Once we have dropped a frame due to bounded queue overflow, do not append later frames
    // behind the hole; drain the contiguous prefix then trigger daemon resync.
    if (this.needsResync) return;
    if (this.pendingFrames.length >= this.maxPendingFrames) {
      this.needsResync = true;
      return;
    }
    this.pendingFrames.push(frame);
    if (!this.pumping && !this.retryTimer) {
      this.kickPump();
    }
  }

  private kickPump(): void {
    if (
      this.closed
      || this.pumping
      || this.retryTimer
      || (this.pendingFrames.length === 0 && !this.hasPendingDurableObligations && !this.startupFailedDrainPending)
    ) {
      return;
    }
    const run = this.pump().finally(() => {
      if (this.pumping === run) this.pumping = undefined;
      if (
        !this.closed
        && !this.retryTimer
        && (this.pendingFrames.length > 0 || this.hasPendingDurableObligations || this.startupFailedDrainPending)
      ) {
        this.kickPump();
      }
    });
    this.pumping = run;
  }

  private async pump(): Promise<void> {
    if (this.hasPendingDurableObligations || this.startupFailedDrainPending) {
      if (this.closed && this.state.status === "degraded") return;
      try {
        this.ownerLease?.assertStillAllowed();
        const includeFailed = this.startupFailedDrainPending;
        const summary = await this.consumer.drainDurableObligations({
          includeFailed,
          shouldStop: () => this.closed,
        });
        if (includeFailed) {
          this.startupFailedDrainPending = false;
        }
        this.applyDurableSummary(summary);
      } catch (error) {
        this.enterDegradedBackoff(error, "durableAfterCommit", undefined);
        return;
      }
    }
    while (this.pendingFrames.length > 0) {
      if (this.closed && this.state.status === "degraded") return;
      const frame = this.pendingFrames[0]!;
      try {
        await this.consumer.prepareDescriptorBurst(this.pendingFrames);
        const result = await this.consumer.handleFrame(frame);
        this.pendingFrames.shift();
        if (result.sequenceGap) {
          // The frame was not applied or acked, and the daemon releases its next projection
          // window only on an ACK of the current one. Waiting would stall both sides silently:
          // drop the queued tail (it sits behind the hole) and reconnect so the daemon replays
          // its unacknowledged backlog from the last ACK. Stay degraded until progress resumes.
          const requestReplay = this.sequenceGapSince === null;
          this.sequenceGapSince ??= this.now();
          this.pendingFrames.length = 0;
          this.needsResync = false;
          this.reconcileStatus();
          if (requestReplay && !this.closed) this.connection.resyncProjections?.();
          return;
        }
        if (
          this.sequenceGapSince !== null
          && (result.outcome === "applied" || result.outcome === "duplicate" || result.lossAccepted)
        ) {
          this.sequenceGapSince = null;
        }
        if (result.daemonEpoch !== undefined && result.throughSeq !== undefined) {
          if (this.state.daemonEpoch === result.daemonEpoch) {
            this.state.throughSeq = Math.max(
              this.state.throughSeq ?? result.throughSeq,
              result.throughSeq,
            );
          } else {
            this.state.daemonEpoch = result.daemonEpoch;
            this.state.throughSeq = result.throughSeq;
          }
        }
        if (result.afterCommitSkipped) {
          this.persistentAfterCommitError = result.afterCommitErrorClass ?? "projection_error";
          this.persistentAfterCommitSince ??= this.now();
        } else if (this.persistentAfterCommitError !== null) {
          const summary = await this.consumer.syncDurableObligations();
          this.hasPendingDurableObligations = summary.pendingCount > 0;
          if (summary.failedCount === 0) {
            this.persistentAfterCommitError = null;
            this.persistentAfterCommitSince = null;
          } else {
            this.persistentAfterCommitError =
              summary.lastFailedErrorClass ?? this.persistentAfterCommitError;
          }
        }
        if (result.ackSkipped) {
          this.unackedTailError = result.ackErrorClass ?? "projection_error";
          this.unackedTailSince ??= this.now();
        } else if (result.outcome !== "gap" && result.daemonEpoch !== undefined) {
          // Daemon ACK is cumulative throughSeq: a later successful ACK supersedes earlier ACK skips.
          this.unackedTailError = null;
          this.unackedTailSince = null;
        }
        this.reconcileStatus();
      } catch (error) {
        // NEVER discard an uncommitted or unsettled head frame on a thrown error.
        // Only a proved, durably recorded poison disposition (quarantineAndSettle) inside
        // consumer.handleFrame may advance past an event; preserve pendingFrames[0] with
        // bounded backoff and visible degraded status until storage/transport recovers.
        const entityId = frame.t === "projection" ? frame.event?.eventId : "gap";
        const seq = frame.t === "projection" ? frame.event?.seq : undefined;
        this.enterDegradedBackoff(error, entityId, seq);
        return;
      }
    }
    if (!this.closed && this.needsResync) {
      this.needsResync = false;
      this.connection.resyncProjections?.();
    }
  }

  private async syncNowStoreSupportTables(): Promise<void> {
    if (!this.nowStore) return;
    const [remotes, memberRows] = await Promise.all([
      listProjectedRemoteAgents(this.db).catch(() => []),
      this.db
        .execute(
          `SELECT t.thread_id, t.name, tm.agent_id, COALESCE(d.name, tm.session_name) AS agent_name
           FROM core_shared_thread_members_v1 tm
           JOIN core_shared_threads_v1 t ON t.thread_id = tm.thread_id
           LEFT JOIN identities_directory_v1 d ON d.agent_id = tm.agent_id
           WHERE tm.left_at IS NULL`,
        )
        .catch(() => ({ rows: [] })),
    ]);
    this.nowStore.syncRemoteAgents(remotes);
    const byThread = new Map<string, Set<string>>();
    for (const row of memberRows.rows) {
      const tid = String(row.thread_id);
      const tname = row.name ? String(row.name) : undefined;
      const rawAid = String(row.agent_id);
      const aid = rawAid.startsWith("legacy-name:") ? rawAid.slice("legacy-name:".length) : rawAid;
      const aname = row.agent_name ? String(row.agent_name) : undefined;
      if (tname) this.nowStore.setThreadAlias?.(tname, tid);
      for (const key of [tid, ...(tname ? [tname] : [])]) {
        let set = byThread.get(key);
        if (!set) {
          set = new Set();
          byThread.set(key, set);
        }
        set.add(aid);
        if (aname) set.add(aname);
      }
    }
    for (const [key, members] of byThread) {
      this.nowStore.setThreadMembers(key, members);
    }
  }

  private async hydrateNowStoreFromDbFallback(): Promise<void> {
    if (!this.nowStore || this.nowStore.hydrated) return;
    const hasLoginNameColumn = await hasRuntimeAccountLoginNameColumn(this.db);
    const accountLoginNameSql = hasLoginNameColumn
      ? "r.account_login_name"
      : "NULL AS account_login_name";
    const [idRows, rtRows] = await Promise.all([
      this.db.execute(
        `SELECT d.agent_id, d.name, d.tier, d.updated_at, m.metadata_json
         FROM identities_directory_v1 d
         LEFT JOIN identities_metadata_v1 m ON m.agent_id = d.agent_id`,
      ),
      this.db.execute(
        `SELECT r.runtime_id, r.agent_id,
                COALESCE(
                  r.session_id,
                  CASE WHEN lower(COALESCE(r.status, 'stopped')) NOT IN ('stopped', 'offline')
                       THEN d.active_session_id
                       ELSE NULL END
                ) AS session_id,
                r.harness, r.mode, r.backend, s.cwd,
                r.status, r.started_at, r.updated_at, r.account_login_handle,
                ${accountLoginNameSql},
                r.model_report_revision, r.model_report_json,
                r.supervision_revision, r.supervision_report_json
         FROM core_shared_runtime_status_v1 r
         LEFT JOIN identities_directory_v1 d ON d.agent_id = r.agent_id
         LEFT JOIN core_shared_sessions_v1 s ON s.session_id = r.runtime_id`,
      ),
    ]);
    if (this.nowStore.hydrated || this.closed) return;
    for (const row of idRows.rows) {
      let metadata: Record<string, unknown> = {};
      try {
        if (row.metadata_json) {
          metadata = JSON.parse(String(row.metadata_json)) as Record<string, unknown>;
        }
      } catch {
        metadata = {};
      }
      const numericUpdated = Number(row.updated_at);
      const updatedAt = Number.isFinite(numericUpdated)
        ? numericUpdated
        : Date.parse(String(row.updated_at ?? "")) || this.now();
      this.nowStore.upsertIdentity(
        {
          agentId: String(row.agent_id),
          name: row.name ? String(row.name) : undefined,
          owner: typeof metadata.owner === "string" ? metadata.owner : undefined,
          role: typeof metadata.role === "string" ? metadata.role : undefined,
          tier: row.tier ? String(row.tier) : undefined,
          metadata,
          accessGrants: metadata.accessGrants,
        },
        updatedAt,
        false,
      );
    }
    for (const row of rtRows.rows) {
      let modelReport: unknown;
      let supervisionReport: unknown;
      try {
        if (row.model_report_json) modelReport = JSON.parse(String(row.model_report_json));
      } catch (err) {
        emitGatewayLog({
          level: "warn",
          event: "projection.hydrate.invalid_json",
          summary: `failed to parse model_report_json during runtime hydration: ${formatErrorForLog(err)}`,
          outcome: "fail",
          agent: String(row.agent_id),
          session_id: row.session_id ? String(row.session_id) : undefined,
          data: {
            column: "model_report_json",
            runtime_id: String(row.runtime_id),
          },
        });
      }
      try {
        if (row.supervision_report_json) supervisionReport = JSON.parse(String(row.supervision_report_json));
      } catch (err) {
        emitGatewayLog({
          level: "warn",
          event: "projection.hydrate.invalid_json",
          summary: `failed to parse supervision_report_json during runtime hydration: ${formatErrorForLog(err)}`,
          outcome: "fail",
          agent: String(row.agent_id),
          session_id: row.session_id ? String(row.session_id) : undefined,
          data: {
            column: "supervision_report_json",
            runtime_id: String(row.runtime_id),
          },
        });
      }
      const status = String(row.status ?? "stopped");
      this.nowStore.upsertRuntime(
        {
          runtimeId: String(row.runtime_id),
          agentId: String(row.agent_id),
          sessionId: row.session_id ? String(row.session_id) : undefined,
          harness: String(row.harness ?? "unknown"),
          mode: String(row.mode ?? "headless"),
          backend: row.backend ? String(row.backend) : undefined,
          cwd: row.cwd ? String(row.cwd) : undefined,
          nativeResumeKey: row.native_resume_key ? String(row.native_resume_key) : undefined,
          presence: status,
          active: status.toLowerCase() !== "stopped" && status.toLowerCase() !== "offline",
          startedAt: row.started_at !== null && row.started_at !== undefined ? Number(row.started_at) : null,
          updatedAt: Number(row.updated_at ?? this.now()),
          ...(row.account_login_handle ? { accountLoginHandle: String(row.account_login_handle) } : {}),
          ...(row.account_login_name ? { accountLoginName: String(row.account_login_name) } : {}),
          ...(modelReport ? { modelReport } : {}),
          ...(supervisionReport ? { supervisionReport } : {}),
        },
        Number(row.updated_at ?? this.now()),
        false,
      );
    }
    this.nowStore.markHydrated(true);
  }

  private handleRawLiveSignal(rawFrame: Record<string, unknown>): void {
    if (this.closed) return;
    if (!this.nowStore) return;
    const occurredAt = typeof rawFrame.occurredAt === "number" ? rawFrame.occurredAt : this.now();
    const applied = this.nowStore.recordRawLiveSignal(rawFrame, occurredAt);
    if (!applied) return;
    const kind = typeof rawFrame.kind === "string"
      ? rawFrame.kind
      : typeof rawFrame.t === "string"
        ? rawFrame.t
        : "";
    const payload =
      (rawFrame.payload && typeof rawFrame.payload === "object" && !Array.isArray(rawFrame.payload)
        ? (rawFrame.payload as Record<string, unknown>)
        : rawFrame);
    if (
      kind === "identity.upserted"
      || kind === "runtime.upserted"
      || kind === "runtime.stopped"
      || kind === "presence.changed"
      || kind === "runtime.subagents.changed"
      || kind === "runtime.supervision.changed"
    ) {
      this.changeBus.publish("runtime-snapshots");
      this.changeBus.publish("fleet-roster");
      this.changeBus.publish("runtimes");
      const runtimeId = typeof payload.runtimeId === "string" && payload.runtimeId ? payload.runtimeId : undefined;
      if (runtimeId) {
        this.changeBus.publish(`runtime:${runtimeId}`);
      }
      const agentId =
        (typeof payload.agentId === "string" && payload.agentId ? payload.agentId : undefined)
        ?? (runtimeId
          ? this.nowStore.getRuntimes({ includeStopped: true }).find((r) => r.runtimeId === runtimeId)?.agentId
          : undefined);
      if (agentId) {
        this.changeBus.publish(`agent-runtimes:${agentId}`);
      }
      const eventId = typeof rawFrame.eventId === "string" && rawFrame.eventId
        ? rawFrame.eventId
        : `raw:${occurredAt}`;
      void publishProjectionPushEvents(
        this.db,
        {
          eventId,
          daemonEpoch: this.nowStore.daemonBootId ?? "raw",
          seq: this.nowStore.liveSeq,
          occurredAt,
          kind: kind as CanonicalProjectionEvent["kind"],
          version: 1,
          payload,
        },
        this.nowStore,
      ).catch(() => undefined);
    }
  }

  private async applyClassBToNowStoreAndNotify(event: CanonicalProjectionEvent): Promise<void> {
    const payload =
      event.payload && typeof event.payload === "object" && !Array.isArray(event.payload)
        ? (event.payload as Record<string, unknown>)
        : {};
    if (this.nowStore) {
      if (event.kind === "message.accepted") {
        this.nowStore.recordThreadHeadFromMessage(payload, event.occurredAt);
      } else if (event.kind === "identity.removed") {
        const agentId = typeof payload.agentId === "string" ? payload.agentId : "";
        if (agentId) this.nowStore.removeIdentity(agentId, event.occurredAt, true);
      } else if (event.kind === "identity.metadata.updated") {
        const agentId = typeof payload.agentId === "string" ? payload.agentId : "";
        if (agentId) {
          this.nowStore.updateIdentityMetadata(
            agentId,
            payload.metadata,
            typeof payload.revision === "number" ? payload.revision : undefined,
            event.occurredAt,
            true,
          );
        }
      } else if (event.kind === "identity.lifecycle") {
        const agentId = typeof payload.agentId === "string" ? payload.agentId : "";
        const action = typeof payload.action === "string" ? payload.action : "upsert";
        if (agentId) {
          if (action === "delete" || action === "removed") {
            this.nowStore.removeIdentity(agentId, event.occurredAt, true);
          } else if (action === "metadata" || action === "metadata.updated") {
            this.nowStore.updateIdentityMetadata(
              agentId,
              payload.metadata,
              typeof payload.revision === "number" ? payload.revision : undefined,
              event.occurredAt,
              true,
            );
          } else {
            this.nowStore.upsertIdentity(payload, event.occurredAt, true);
          }
        }
        this.nowStore.bumpAuthRevision("evt.identity.lifecycle");
      } else if (event.kind === "thread.membership.changed") {
        const threadId = typeof payload.threadId === "string" ? payload.threadId : "";
        const threadName = typeof payload.name === "string" ? payload.name : undefined;
        const members = Array.isArray(payload.members) ? payload.members : [];
        const keys = members.flatMap((m) => {
          if (typeof m === "string") return [m];
          if (m && typeof m === "object") {
            const rec = m as Record<string, unknown>;
            return [rec.agentId, rec.name].filter((v): v is string => typeof v === "string" && v.length > 0);
          }
          return [];
        });
        if (threadId && threadName) this.nowStore.setThreadAlias?.(threadName, threadId);
        if (threadId) this.nowStore.setThreadMembers(threadId, keys);
        if (threadName) this.nowStore.setThreadMembers(threadName, keys);
      } else if (event.kind === "grant.audit") {
        const agentId = typeof payload.agentId === "string" ? payload.agentId : "";
        if (agentId && Array.isArray(payload.accessGrants)) {
          this.nowStore.upsertIdentity({ agentId, accessGrants: payload.accessGrants }, event.occurredAt, true);
        }
        this.nowStore.bumpAuthRevision("evt.grant.audit");
      }
    }
    const durableTopic = durableTopicForKind(event.kind);
    if (durableTopic) {
      const notice = { topic: durableTopic };
      this.onDurableEventCommitted?.(notice);
      notifyDurableEventCommitted(notice);
    }
  }

  async close(): Promise<void> {
    this.closed = true;
    if (this.retryTimer) {
      clearTimeout(this.retryTimer);
      this.retryTimer = undefined;
    }
    if (this.pruneTimer) {
      clearTimeout(this.pruneTimer);
      this.pruneTimer = undefined;
    }
    this.retentionDirty = false;
    for (const resolveYield of [...this.yieldResolvers]) {
      resolveYield();
    }
    this.unsubscribe?.();
    this.unsubscribe = undefined;
    this.unsubscribeRawLive?.();
    this.unsubscribeRawLive = undefined;
    this.unsubscribePeerRoster?.();
    this.unsubscribePeerRoster = undefined;
    if (this.hotCacheConsumer) {
      await this.hotCacheConsumer.stop().catch(() => undefined);
      this.hotCacheConsumer = undefined;
    }
    await Promise.allSettled([this.pumping, this.reconcileRunning, this.pruneRunning]);
    this.ownerLease?.release();
    this.ownerLease = undefined;
  }
}

function isBootstrapSnapshotFrame(frame: unknown): boolean {
  if (!frame || typeof frame !== "object") return false;
  const t = (frame as { t?: unknown }).t;
  return t === "bootstrap.snapshot" || t === "bootstrapSnapshot" || t === "BootstrapSnapshot";
}

function isQueuedExactDuplicate(
  queue: readonly ProjectionFrame[],
  event: CanonicalProjectionEvent,
): boolean {
  if (!event || typeof event !== "object") return false;
  for (const queued of queue) {
    if (
      (queued.t === "projection" || queued.t === "durable.event" || queued.t === "raw.durable")
      && queued.event?.daemonEpoch === event.daemonEpoch
      && queued.event?.seq === event.seq
      && queued.event?.eventId === event.eventId
    ) {
      return true;
    }
  }
  return false;
}

function projectionChangeKeys(event: CanonicalProjectionEvent): string[] {
  if (event.kind === "identity.metadata.updated") {
    if (!event.payload || typeof event.payload !== "object" || Array.isArray(event.payload)) return [];
    const payload = event.payload as Record<string, unknown>;
    const keys = ["agent-metadata", "fleet-roster"];
    addKey(keys, "agent-metadata", payload.agentId);
    return [...new Set(keys)];
  }
  if (["runtime.upserted", "runtime.stopped", "presence.changed", "runtime.subagents.changed", "runtime.supervision.changed"].includes(event.kind)) {
    if (!event.payload || typeof event.payload !== "object" || Array.isArray(event.payload)) return [];
    const payload = event.payload as Record<string, unknown>;
    const keys = ["runtimes"];
    addKey(keys, "runtime", payload.runtimeId);
    addKey(keys, "agent-runtimes", payload.agentId);
    return keys;
  }
  if (event.kind === "delivery.settled") {
    if (!event.payload || typeof event.payload !== "object" || Array.isArray(event.payload)) return [];
    const state = (event.payload as Record<string, unknown>).state;
    return state === "error" || state === "unknown" ? ["notifications"] : [];
  }
  if (event.kind !== "message.accepted" && event.kind !== "notification.emitted") return [];
  if (!event.payload || typeof event.payload !== "object" || Array.isArray(event.payload)) return [];
  const payload = event.payload as Record<string, unknown>;
  const keys: string[] = [];
  addKey(keys, "thread", payload.threadId);
  addKey(keys, "thread-name", payload.threadName ?? payload.thread ?? payload.toName);
  addKey(keys, "topic", payload.topic);
  if (event.kind === "message.accepted") {
    addKey(keys, "dm", payload.fromAgentId);
    addKey(keys, "dm", payload.toAgentId);
    addKey(keys, "dm-name", payload.fromName);
    addKey(keys, "dm-name", payload.toName);
  }
  if (event.kind === "notification.emitted") keys.push("notifications");
  return [...new Set(keys)];
}

function addKey(keys: string[], prefix: string, value: unknown): void {
  if (typeof value === "string" && value.length > 0) keys.push(`${prefix}:${value}`);
}

async function publishProjectionPushEvents(
  db: Client,
  event: CanonicalProjectionEvent,
  nowStore?: GatewayNowStore,
): Promise<void> {
  if (!event.payload || typeof event.payload !== "object" || Array.isArray(event.payload)) return;
  const payload = event.payload as Record<string, unknown>;
  const seq = Number.isSafeInteger(event.seq) && event.seq > 0 ? event.seq : null;

  if (event.kind === "runtime.upserted") {
    const agentId = typeof payload.agentId === "string" ? payload.agentId.trim() : "";
    const runtimeId = typeof payload.runtimeId === "string" ? payload.runtimeId.trim() : "";
    if (!agentId || !runtimeId) return;
    const sessionId =
      typeof payload.sessionId === "string" && payload.sessionId.trim()
        ? payload.sessionId.trim()
        : runtimeId;
    const isStopped = payload.active === false || payload.presence === "stopped";
    let startedAt =
      typeof payload.startedAt === "number" && Number.isFinite(payload.startedAt) && payload.startedAt > 0
        ? payload.startedAt
        : undefined;
    if (startedAt === undefined && nowStore?.hydrated) {
      const rt = nowStore.getAgentRuntimesFor(agentId, { includeStopped: true })?.runtimes
        .find((r) => r.runtimeId === runtimeId);
      if (rt && rt.startedAt > 0) startedAt = rt.startedAt;
    }
    if (startedAt === undefined) {
      const row = (
        await db.execute({
          sql: "SELECT started_at, updated_at FROM core_shared_runtime_status_v1 WHERE runtime_id = ? LIMIT 1",
          args: [runtimeId],
        })
      ).rows[0];
      const rawStarted = Number(row?.started_at ?? row?.updated_at ?? event.occurredAt);
      if (Number.isFinite(rawStarted) && rawStarted > 0) startedAt = rawStarted;
    }
    const effectiveStartedAt = startedAt ?? (event.occurredAt > 0 ? event.occurredAt : Date.now());
    const member = nowStore?.hydrated
      ? nowStore.getMemberByTarget({ agentId, sessionId, includeOffline: true })
      : await canonicalMemberByTarget(db, {
          agentId,
          sessionId,
          includeOffline: true,
        }).catch(() => undefined);
    const active = gatewayPushEvents.activeLifecycleCommandFor(agentId);
    gatewayPushEvents.emitAgentLifecycle({
      commandId: active?.commandId ?? null,
      agentId,
      sessionId,
      action: active?.action ?? (isStopped ? "stop" : "start"),
      phase: isStopped ? "stopped" : "ready",
      detail: isStopped ? "stopped" : (typeof payload.presence === "string" ? payload.presence : "online"),
      incarnation: { id: runtimeId, startedAt: effectiveStartedAt },
      incarnationRevision: seq,
      member: member ? { ...member } : null,
    });
    if (payload.modelReport != null) {
      gatewayPushEvents.invalidateSessionModel({ agentId, sessionId, runtimeId });
    }
    return;
  }

  if (event.kind === "runtime.stopped") {
    const runtimeId = typeof payload.runtimeId === "string" ? payload.runtimeId.trim() : "";
    if (!runtimeId) return;
    const ramRuntime = nowStore?.hydrated
      ? nowStore.getRuntimes({ includeStopped: true }).find((r) => r.runtimeId === runtimeId)
      : undefined;
    const row = ramRuntime
      ? undefined
      : (
          await db.execute({
            sql: `SELECT r.agent_id,
                         COALESCE(
                           r.session_id,
                           CASE WHEN lower(COALESCE(r.status, 'stopped')) NOT IN ('stopped', 'offline')
                                THEN d.active_session_id
                                ELSE NULL END
                         ) AS session_id,
                         r.started_at, r.updated_at
                  FROM core_shared_runtime_status_v1 r
                  LEFT JOIN identities_directory_v1 d ON d.agent_id = r.agent_id
                  WHERE r.runtime_id = ?
                  LIMIT 1`,
            args: [runtimeId],
          })
        ).rows[0];
    const agentId =
      (typeof payload.agentId === "string" && payload.agentId.trim()) ||
      ramRuntime?.agentId ||
      (typeof row?.agent_id === "string" && row.agent_id.trim()) ||
      gatewayPushEvents.resolveAgentId({ sessionId: runtimeId });
    if (!agentId) return;
    const sessionId =
      (typeof payload.sessionId === "string" && payload.sessionId.trim()) ||
      (typeof row?.session_id === "string" && row.session_id.trim()) ||
      runtimeId;
    const rawStarted = ramRuntime
      ? (ramRuntime.startedAt > 0 ? ramRuntime.startedAt : event.occurredAt)
      : Number(row?.started_at ?? row?.updated_at ?? event.occurredAt);
    const effectiveStartedAt =
      Number.isFinite(rawStarted) && rawStarted > 0
        ? rawStarted
        : (event.occurredAt > 0 ? event.occurredAt : Date.now());
    const member = nowStore?.hydrated
      ? nowStore.getMemberByTarget({ agentId, sessionId, includeOffline: true })
      : await canonicalMemberByTarget(db, {
          agentId,
          sessionId,
          includeOffline: true,
        }).catch(() => undefined);
    const active = gatewayPushEvents.activeLifecycleCommandFor(agentId);
    gatewayPushEvents.emitAgentLifecycle({
      commandId: active?.commandId ?? null,
      agentId,
      sessionId,
      action: active?.action ?? "stop",
      phase: "stopped",
      detail: "stopped",
      incarnation: { id: runtimeId, startedAt: effectiveStartedAt },
      incarnationRevision: seq,
      member: member ? { ...member } : null,
    });
    return;
  }

  if (event.kind === "identity.removed") {
    const agentId = typeof payload.agentId === "string" ? payload.agentId.trim() : "";
    if (!agentId) return;
    const active = gatewayPushEvents.activeLifecycleCommandFor(agentId);
    gatewayPushEvents.emitAgentLifecycle({
      commandId: active?.commandId ?? null,
      agentId,
      sessionId: active?.sessionId ?? null,
      action: active?.action ?? "delete",
      phase: "completed",
      detail: "deleted",
      incarnation: null,
      incarnationRevision: null,
      member: null,
    });
  }
}

let processService: Promise<GatewayProjectionService | undefined> | undefined;
let activeService: GatewayProjectionService | undefined;
let endpointRetryTimer: ReturnType<typeof setTimeout> | undefined;

/** Read-only status for the process-local projection consumer, if started. */
export function gatewayProjectionStatus(): GatewayProjectionStatus | undefined {
  return activeService?.status();
}

/** Read-only cached storage and retention diagnostics for the process-local Gateway store. */
export function gatewayStorageStatus(): GatewayProjectionStorageStatus | undefined {
  return activeService?.storageStatus();
}

/** Trigger an immediate best-effort member reconciliation on the active process service. */
export async function reconcileGatewayProjectionMembers(): Promise<void> {
  await activeService?.reconcileMembersNow();
}

/** Attach the process projection once the daemon publishes its stream endpoint. */
export function startGatewayProjectionService(
  options: GatewayProjectionServiceOptions = {},
): Promise<GatewayProjectionService | undefined> {
  if (processService) return processService;
  if (endpointRetryTimer) return Promise.resolve(undefined);
  const connection = sharedDaemonPushConnector() as DaemonPushConnection | undefined;
  if (!connection) {
    // A Gateway can be healthy before the daemon is started. Keep its single
    // owner waiting for the manifest rather than caching an absent projection.
    endpointRetryTimer = setTimeout(() => {
      endpointRetryTimer = undefined;
      void startGatewayProjectionService(options).catch((error) => {
        const diagnostic = formatErrorForLog(error, {
          component: "projection",
          operation: "late-start",
          fallbackClass: "projection_error",
        });
        process.stderr.write(`[gateway:projection] startup error: ${diagnostic}\n`);
      });
    }, DAEMON_ENDPOINT_RETRY_MS);
    endpointRetryTimer.unref?.();
    return Promise.resolve(undefined);
  }
  const pending = startProcessService(options, connection).catch((error) => {
    if (processService === pending) {
      processService = undefined;
      activeService = undefined;
    }
    throw error;
  });
  processService = pending;
  return processService;
}

export async function stopGatewayProjectionService(): Promise<void> {
  clearTimeout(endpointRetryTimer);
  endpointRetryTimer = undefined;
  const service = await processService;
  processService = undefined;
  activeService = undefined;
  await service?.close();
}

async function startProcessService(
  options: GatewayProjectionServiceOptions,
  connection: DaemonPushConnection,
): Promise<GatewayProjectionService | undefined> {
  if (!connection?.subscribeProjections || !connection.ackProjection) return undefined;
  const projectionConnection: GatewayProjectionConnection = {
    // A stale socket can fail the first handshake while the shared connector
    // is already retrying. Keep the projection subscribed for the next replay.
    ready: connection.ready.catch(() => undefined),
    get rawEventQueueSupported() {
      return connection.rawEventQueueSupported;
    },
    subscribeProjections: (handlers) => connection.subscribeProjections!(handlers),
    ...(connection.subscribeRawLive
      ? { subscribeRawLive: (handlers) => connection.subscribeRawLive!(handlers) }
      : {}),
    ackProjection: (ack) => connection.ackProjection!(ack),
    resyncProjections: () => connection.resyncProjections?.(),
    close: () => undefined,
  };
  const storeClient = await getGatewayStore();
  if (process.env.VITEST !== "true") {
    bindGatewayStreamDb(storeClient, getSharedGatewayStreamDb());
  }
  const hotCache = options.hotCache ?? getGatewayHotCache();
  const service = new GatewayProjectionService(
    storeClient,
    projectionConnection,
    gatewayChangeBus,
    {
      fetchDurableAgentIds: () => fetchDaemonDurableAgentIds(),
      enableRetention: true,
      retention: gatewayProjectionRetentionConfig(),
      durableRetention: gatewayDurableRetentionConfig(),
      nowStore: gatewayNowStore,
      skipClassAProjectionEventLog: true,
      ...options,
      ...(hotCache ? { hotCache } : {}),
    },
  );
  activeService = service;
  await service.start();
  return service;
}
