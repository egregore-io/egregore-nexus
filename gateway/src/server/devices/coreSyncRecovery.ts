import type { Client } from "@libsql/client";
import type { DeviceAuthoritySync } from "./coreSync";
import {
  DeviceStoreError,
  reconcileSinglePendingDevice,
  reconcilePendingRemoteAccessPolicy,
  recordAccessAudit,
} from "./store";

export interface PermanentDeviceSyncFailure {
  deviceId: string;
  status: "active" | "revoked";
  grantRevision: number;
  reason: string;
  failedAt: number;
}

export interface CoreDeviceSyncRecoveryDiagnostics {
  running: boolean;
  timerArmed: boolean;
  consecutiveFailures: number;
  inFlightDevices: string[];
  permanentFailures: PermanentDeviceSyncFailure[];
}

export interface CoreDeviceSyncRecoveryOptions {
  db: Client | (() => Promise<Client>);
  sync: DeviceAuthoritySync;
  initialBackoffMs?: number;
  maxBackoffMs?: number;
  uncertainCommitHorizonMs?: number;
  now?: () => number;
  isPermanentError?: (error: unknown) => boolean;
}

export interface CoreSyncWakeOptions {
  /** Minimum grant_revision expected from an uncertain write (default 1). */
  minRevision?: number;
  /** Optional status expected from an uncertain write ("active" | "revoked"). */
  expectedStatus?: "active" | "revoked";
  /** Set false for non-uncertain wakes (defaults to true whenever deviceId is supplied). */
  uncertain?: boolean;
}

const DEFAULT_INITIAL_BACKOFF_MS = 250;
const DEFAULT_MAX_BACKOFF_MS = 30_000;
const DEFAULT_UNCERTAIN_COMMIT_HORIZON_MS = 5_000;

/**
 * Standard JSON-RPC 2.0 + Nexus daemon IPC numeric error codes that represent permanent
 * validation/authorization/conflict rejections (never transient transport/timeout failures).
 */
const PERMANENT_DAEMON_IPC_CODES = new Map<number, number>([
  [-32700, 400], // PARSE_ERROR
  [-32600, 400], // INVALID_REQUEST
  [-32601, 400], // METHOD_NOT_FOUND
  [-32602, 400], // INVALID_PARAMS
  [-32001, 401], // UNAUTHORIZED
  [-32004, 403], // PROJECT_SCOPE_VIOLATION
  [-32012, 409], // CONFLICT
  [-32014, 412], // PRECONDITION_FAILED
  [-32015, 403], // FORBIDDEN
]);

const PERMANENT_STRING_CODES = new Set([
  "invalid_params",
  "invalid_argument",
  "forbidden",
  "unauthorized",
  "conflict",
  "precondition_failed",
  "permanent_rejection",
  "device_authority_sync_rejected",
]);

function isPermanentHttpStatus(status: number): boolean {
  return status >= 400 && status < 500 && status !== 408 && status !== 429;
}

export interface CoreSyncErrorClassification {
  permanent: boolean;
  httpStatus: number;
}

/**
 * Unified permanent-vs-transient classifier shared by `wrapSyncError` and the automatic
 * recovery coordinator. Handles `DeviceStoreError`, real `DaemonIpcError` (numeric `code` +
 * optional `data`), and HTTP-like errors while keeping 408/429/5xx/timeouts transient.
 */
export function classifyCoreSyncError(error: unknown): CoreSyncErrorClassification {
  if (error instanceof DeviceStoreError) {
    return {
      permanent: isPermanentHttpStatus(error.status),
      httpStatus: error.status,
    };
  }
  if (error && typeof error === "object") {
    const rec = error as Record<string, unknown>;
    if (typeof rec.status === "number") {
      if (isPermanentHttpStatus(rec.status)) {
        return { permanent: true, httpStatus: rec.status };
      }
      if (rec.status === 408 || rec.status === 429) {
        return { permanent: false, httpStatus: 503 };
      }
    }
    if (typeof rec.code === "number") {
      const mapped = PERMANENT_DAEMON_IPC_CODES.get(rec.code);
      if (mapped !== undefined) {
        return { permanent: true, httpStatus: mapped };
      }
    }
    if (rec.data && typeof rec.data === "object") {
      const data = rec.data as Record<string, unknown>;
      const dataStatus =
        typeof data.httpStatus === "number"
          ? data.httpStatus
          : typeof data.status === "number"
            ? data.status
            : undefined;
      if (dataStatus !== undefined) {
        if (isPermanentHttpStatus(dataStatus)) {
          return { permanent: true, httpStatus: dataStatus };
        }
        if (dataStatus === 408 || dataStatus === 429) {
          return { permanent: false, httpStatus: 503 };
        }
      }
      if (typeof data.code === "string" && PERMANENT_STRING_CODES.has(data.code.toLowerCase())) {
        return { permanent: true, httpStatus: 400 };
      }
    }
    if (typeof rec.code === "string" && PERMANENT_STRING_CODES.has(rec.code.toLowerCase())) {
      return { permanent: true, httpStatus: 400 };
    }
  }
  return { permanent: false, httpStatus: 503 };
}

export function defaultIsPermanentCoreSyncError(error: unknown): boolean {
  return classifyCoreSyncError(error).permanent;
}

const coordinatorsByDb = new WeakMap<object, CoreDeviceAuthorityRecoveryCoordinator>();

/**
 * Shared FIFO per-device in-flight ownership tail map across direct `approveDeviceEnrollment`,
 * `reconcileSinglePendingDevice`, and `CoreDeviceAuthorityRecoveryCoordinator`.
 * Each contender publishes its own tail slot synchronously BEFORE awaiting the prior tail, so
 * 3+ concurrent contenders serialize strictly one-at-a-time with zero duplicate Core RPCs.
 */
const activeDeviceSyncFlights = new Map<string, Promise<unknown>>();

export function isDeviceSyncInFlight(deviceId: string): boolean {
  return activeDeviceSyncFlights.has(deviceId);
}

export async function runWithSharedDeviceSyncFlight<T>(
  deviceId: string,
  fn: () => Promise<T>,
): Promise<T> {
  const prev = activeDeviceSyncFlights.get(deviceId);
  let release!: () => void;
  const mine = new Promise<void>((resolve) => {
    release = resolve;
  });
  const chained = (prev ? prev.catch(() => undefined) : Promise.resolve()).then(() => mine);
  activeDeviceSyncFlights.set(deviceId, chained);
  if (prev) {
    await prev.catch(() => undefined);
  }
  try {
    return await fn();
  } finally {
    if (activeDeviceSyncFlights.get(deviceId) === chained) {
      activeDeviceSyncFlights.delete(deviceId);
    }
    release();
  }
}

export function registerCoreDeviceSyncRecovery(
  db: object,
  coordinator: CoreDeviceAuthorityRecoveryCoordinator,
): void {
  coordinatorsByDb.set(db, coordinator);
}

export function unregisterCoreDeviceSyncRecovery(
  db: object,
  coordinator: CoreDeviceAuthorityRecoveryCoordinator,
): void {
  if (coordinatorsByDb.get(db) === coordinator) {
    coordinatorsByDb.delete(db);
  }
}

/**
 * Wake the automatic Gateway recovery coordinator registered for `db` after an uncertain
 * write or transient Core sync failure. No-op if no coordinator is registered.
 */
export function notifyCoreDeviceSyncPending(
  db: object,
  deviceId?: string,
  options?: CoreSyncWakeOptions,
): void {
  const coordinator = coordinatorsByDb.get(db);
  if (coordinator) {
    coordinator.wake(deviceId, options);
  }
}

/**
 * Event-driven Gateway recovery coordinator for `core_sync_pending = 1` device/policy rows.
 * - Wakes on Gateway startup (`start()`) and on uncertain writes / transient failures (`wake()`).
 * - Shares per-device in-flight ownership with direct approval/reconcile paths (zero duplicate RPCs).
 * - Keyset-paginates pending rows to empty even past permanently rejected rows or adapter page caps.
 * - Uses bounded exponential backoff with a capped delay while retryable work or failed reads remain.
 * - Stops all timers immediately once no retryable work remains or on `stop()` (zero idle polling).
 * - Permanent rejections stay blocked (`core_sync_pending = 1`) and visible via `getDiagnostics()`.
 */
export class CoreDeviceAuthorityRecoveryCoordinator {
  private readonly getDb: () => Promise<Client>;
  private readonly sync: DeviceAuthoritySync;
  private readonly initialBackoffMs: number;
  private readonly maxBackoffMs: number;
  private readonly uncertainCommitHorizonMs: number;
  private readonly now: () => number;
  private readonly isPermanentError: (error: unknown) => boolean;

  private stopped = false;
  private draining = false;
  private rerunRequested = false;
  private consecutiveFailures = 0;
  private timer: ReturnType<typeof setTimeout> | null = null;
  private activeDrainPromise: Promise<void> | null = null;
  private readonly inFlightDevices = new Set<string>();
  private readonly permanentFailures = new Map<string, PermanentDeviceSyncFailure>();
  private readonly uncertainTargets = new Map<
    string,
    { minRevision: number; expectedStatus?: "active" | "revoked"; deadlineAt: number }
  >();
  private registeredDb: object | null = null;

  constructor(options: CoreDeviceSyncRecoveryOptions) {
    if (typeof options.db === "function") {
      this.getDb = options.db;
    } else {
      const fixedDb = options.db;
      this.getDb = async () => fixedDb;
      this.registeredDb = fixedDb;
      registerCoreDeviceSyncRecovery(fixedDb, this);
    }
    this.sync = options.sync;
    this.initialBackoffMs = Math.max(1, options.initialBackoffMs ?? DEFAULT_INITIAL_BACKOFF_MS);
    this.maxBackoffMs = Math.max(this.initialBackoffMs, options.maxBackoffMs ?? DEFAULT_MAX_BACKOFF_MS);
    this.uncertainCommitHorizonMs = Math.max(
      this.initialBackoffMs,
      options.uncertainCommitHorizonMs ?? DEFAULT_UNCERTAIN_COMMIT_HORIZON_MS,
    );
    this.now = options.now ?? (() => Date.now());
    this.isPermanentError = options.isPermanentError ?? defaultIsPermanentCoreSyncError;
  }

  /**
   * Startup hook: immediately drains any pre-existing pending rows without waiting for an API request.
   */
  start(): void {
    if (this.stopped) return;
    this.wake();
  }

  /**
   * Event-driven wake after uncertain write, transient failure, or startup.
   * When `deviceId` is supplied (unless `options.uncertain === false`), retains that target across
   * clean empty/old reads until observed or the bounded commit horizon elapses.
   */
  wake(deviceId?: string, options?: CoreSyncWakeOptions): void {
    if (this.stopped) return;
    if (deviceId && options?.uncertain !== false) {
      const prev = this.uncertainTargets.get(deviceId);
      const minRevision = Math.max(prev?.minRevision ?? 1, options?.minRevision ?? 1);
      const expectedStatus = options?.expectedStatus ?? prev?.expectedStatus;
      const deadlineAt = Math.max(prev?.deadlineAt ?? 0, this.now() + this.uncertainCommitHorizonMs);
      this.uncertainTargets.set(deviceId, { minRevision, expectedStatus, deadlineAt });
    }
    this.clearTimer();
    if (this.draining) {
      this.rerunRequested = true;
      return;
    }
    this.activeDrainPromise = this.runDrainLoop().finally(() => {
      this.activeDrainPromise = null;
    });
  }

  async stop(): Promise<void> {
    this.stopped = true;
    this.rerunRequested = false;
    this.clearTimer();
    if (this.registeredDb) {
      unregisterCoreDeviceSyncRecovery(this.registeredDb, this);
      this.registeredDb = null;
    }
    if (this.activeDrainPromise) {
      await this.activeDrainPromise.catch(() => undefined);
    }
  }

  getDiagnostics(): CoreDeviceSyncRecoveryDiagnostics {
    return {
      running: !this.stopped,
      timerArmed: this.timer !== null,
      consecutiveFailures: this.consecutiveFailures,
      inFlightDevices: [...this.inFlightDevices],
      permanentFailures: [...this.permanentFailures.values()],
    };
  }

  private clearTimer(): void {
    if (this.timer !== null) {
      clearTimeout(this.timer);
      this.timer = null;
    }
  }

  private scheduleBackoff(): void {
    if (this.stopped || this.timer !== null) return;
    this.consecutiveFailures += 1;
    const exponent = Math.min(this.consecutiveFailures - 1, 16);
    const delayMs = Math.min(this.maxBackoffMs, this.initialBackoffMs * 2 ** exponent);
    this.timer = setTimeout(() => {
      this.timer = null;
      this.wake();
    }, delayMs);
    this.timer.unref?.();
  }

  private async runDrainLoop(): Promise<void> {
    this.draining = true;
    try {
      while (!this.stopped) {
        this.rerunRequested = false;
        let hadRetryableFailure = false;
        let remainingRetryableWork = false;
        let deferredToActiveFlight = false;
        let hasUnobservedUncertainTarget = false;
        const observedPendingDevices = new Map<string, { status: "active" | "revoked"; grantRevision: number }>();

        try {
          const db = await this.getDb();
          if (!this.registeredDb) {
            this.registeredDb = db;
            registerCoreDeviceSyncRecovery(db, this);
          }

          // 1. Reconcile pending remote_access policy if needed.
          try {
            await reconcilePendingRemoteAccessPolicy(db, this.sync);
          } catch (error) {
            if (!this.isPermanentError(error)) {
              hadRetryableFailure = true;
            }
          }

          // 2. Keyset-paginate pending device rows until a page returns 0 rows, so adapter
          // row/byte caps or permanently-rejected prefix rows can never strand later rows.
          let cursorApprovedAt = -1;
          let cursorDeviceId = "";
          for (;;) {
            if (this.stopped) break;
            const pendingRes = await db.execute({
              sql: `SELECT device_id, status, grant_revision, COALESCE(approved_at, 0) AS approved_at
                    FROM gateway_owner_devices
                    WHERE core_sync_pending = 1
                      AND COALESCE(role, 'device') = 'device'
                      AND (COALESCE(approved_at, 0) > ? OR (COALESCE(approved_at, 0) = ? AND device_id > ?))
                    ORDER BY COALESCE(approved_at, 0) ASC, device_id ASC`,
              args: [cursorApprovedAt, cursorApprovedAt, cursorDeviceId],
            });
            if (pendingRes.rows.length === 0) break;

            for (const row of pendingRes.rows) {
              const deviceId = String(row.device_id);
              const approvedAt = Number(row.approved_at ?? 0);
              cursorApprovedAt = approvedAt;
              cursorDeviceId = deviceId;
              if (this.stopped) break;

              const status = String(row.status) === "revoked" ? "revoked" : "active";
              const grantRevision = Number(row.grant_revision ?? 1);
              observedPendingDevices.set(deviceId, { status, grantRevision });
              const unc = this.uncertainTargets.get(deviceId);
              if (
                unc &&
                grantRevision >= unc.minRevision &&
                (!unc.expectedStatus || status === unc.expectedStatus)
              ) {
                this.uncertainTargets.delete(deviceId);
              }

              const prevPerm = this.permanentFailures.get(deviceId);
              if (prevPerm && prevPerm.status === status && prevPerm.grantRevision === grantRevision) {
                continue;
              }
              if (prevPerm) {
                this.permanentFailures.delete(deviceId);
              }

              // Coalesce with any direct or concurrent sync already in flight for this deviceId.
              if (this.inFlightDevices.has(deviceId) || isDeviceSyncInFlight(deviceId)) {
                deferredToActiveFlight = true;
                const active = activeDeviceSyncFlights.get(deviceId);
                if (active) {
                  void active.finally(() => {
                    if (!this.stopped) this.wake(deviceId, { uncertain: false });
                  });
                }
                continue;
              }

              this.inFlightDevices.add(deviceId);
              try {
                const outcome = await reconcileSinglePendingDevice(db, this.sync, deviceId);
                if (outcome === "more_work") {
                  remainingRetryableWork = true;
                } else {
                  this.permanentFailures.delete(deviceId);
                }
              } catch (error) {
                if (this.isPermanentError(error)) {
                  const reason = error instanceof Error ? error.message : String(error);
                  this.permanentFailures.set(deviceId, {
                    deviceId,
                    status,
                    grantRevision,
                    reason,
                    failedAt: this.now(),
                  });
                  await recordAccessAudit(db, {
                    occurredAt: this.now(),
                    eventType: "device.core_sync_permanent_failure",
                    actorKind: "system",
                    deviceId,
                    outcome: "denied",
                    reason,
                  }).catch(() => undefined);
                } else {
                  hadRetryableFailure = true;
                }
              } finally {
                this.inFlightDevices.delete(deviceId);
              }
            }
          }
          // 3. Retain uncertain target IDs across clean empty/old reads until observed or
          // definitively settled (confirmed at >= minRevision) or bounded commit horizon elapses.
          for (const [uncDeviceId, unc] of [...this.uncertainTargets.entries()]) {
            if (this.stopped) break;
            if (observedPendingDevices.has(uncDeviceId)) {
              const obs = observedPendingDevices.get(uncDeviceId)!;
              if (
                obs.grantRevision >= unc.minRevision &&
                (!unc.expectedStatus || obs.status === unc.expectedStatus)
              ) {
                this.uncertainTargets.delete(uncDeviceId);
                continue;
              }
            }
            const checkRes = await db.execute({
              sql: `SELECT status, grant_revision, core_sync_pending, last_synced_grant_revision
                    FROM gateway_owner_devices
                    WHERE device_id = ?
                    LIMIT 1`,
              args: [uncDeviceId],
            });
            const cur = checkRes.rows[0];
            if (cur) {
              const curStatus = String(cur.status) === "revoked" ? "revoked" : "active";
              const curRev = Number(cur.grant_revision ?? 0);
              const curPending = Number(cur.core_sync_pending ?? 0);
              const curSynced = Number(cur.last_synced_grant_revision ?? 0);
              const matchesExpected =
                curRev >= unc.minRevision &&
                (!unc.expectedStatus || curStatus === unc.expectedStatus);
              if (matchesExpected && curPending === 0 && curSynced >= curRev) {
                this.uncertainTargets.delete(uncDeviceId);
                continue;
              }
              if (matchesExpected && curPending === 1) {
                // Late commit became visible right now — rerun drain immediately!
                this.uncertainTargets.delete(uncDeviceId);
                remainingRetryableWork = true;
                continue;
              }
            }
            if (this.now() >= unc.deadlineAt) {
              this.uncertainTargets.delete(uncDeviceId);
            } else {
              hasUnobservedUncertainTarget = true;
            }
          }
        } catch (error) {
          if (!this.isPermanentError(error)) {
            hadRetryableFailure = true;
          }
        }

        if (this.stopped) {
          this.clearTimer();
          break;
        }
        if (this.rerunRequested || remainingRetryableWork) {
          if (!hadRetryableFailure) {
            this.consecutiveFailures = 0;
            continue;
          }
        }
        if (hadRetryableFailure || hasUnobservedUncertainTarget) {
          this.scheduleBackoff();
          break;
        }
        if (deferredToActiveFlight) {
          // Active flight's finally() will wake us if anything remains pending; no timer needed.
          this.consecutiveFailures = 0;
          this.clearTimer();
          break;
        }
        // Zero retryable work remains — reset backoff and leave ZERO timers armed (no idle polling).
        this.consecutiveFailures = 0;
        this.clearTimer();
        break;
      }
    } finally {
      this.draining = false;
    }
  }
}

export function startGatewayCoreDeviceSyncRecovery(
  options: CoreDeviceSyncRecoveryOptions,
): CoreDeviceAuthorityRecoveryCoordinator {
  const coordinator = new CoreDeviceAuthorityRecoveryCoordinator(options);
  coordinator.start();
  return coordinator;
}
