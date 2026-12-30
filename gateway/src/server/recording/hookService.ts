import type { Client } from "@libsql/client";
import { randomBytes } from "node:crypto";
import type { WorkerCloseMode } from "../hooks/persistentProcessRunner";
import { dirname, join } from "node:path";
import type { Server } from "node:http";
import type { AddressInfo } from "node:net";
import { performance } from "node:perf_hooks";
import { sharedDaemonPushConnector, type DaemonPushConnection } from "../agui/daemonPushRelay.mjs";
import { gatewayPushEvents } from "../agui/pushEventsBus.mjs";
import { callDaemonQuery, GATEWAY_SERVICE_IPC_CALLER, resolveNexusHome } from "../daemon/ipc";
import { AgentEventHook, agentHookRequest } from "../hooks/agentEventHook";
import { ProcessingAdapterError } from "../hooks/processingAdapter";
import { acquireRecordingRoot, deriveVerifiedRecordingConfig, recordingConfig, recordingDisabledReason, RecordingError, type RecordingConfig } from "./config";
import { currentTraceId, emitGatewayLog, mintTraceId } from "../logging/nexusLogsDb";
import { createDirectRecordingReader, type DirectRecordingHealth } from "./directReader";
import { ALLOWED_EVENT_KINDS } from "./eventKinds";
import { recordingRegistry, type RecordingBinding, type RecordingReader } from "./registry";
import {
  DEFAULT_BATCH_BYTES, DEFAULT_BATCH_SIZE, DEFAULT_FLUSH_INTERVAL_MS,
  HotCacheLaneDispatcher, HotCacheStore,
  type HotCacheDispatcherLimits, type HotCacheEventRow,
} from "./hotCacheSqlite";
import { getGatewayHotCache } from "./hotCacheRuntime";
import { getGatewayStore } from "../store/client";
import {
  GatewayHotCacheCursorRepo,
  type HotCacheCursorStore,
} from "../store/repos/hotCacheCursors";

const generation = "nexus-pact-hook-v1";
const laneKey = (binding: RecordingBinding) => JSON.stringify([binding.agentId, binding.sessionId]);

/**
 * Explicit PACT lane selector for sharing one process-wide HotCacheStore with
 * outbound-push ("fanout:*"), history-projection ("projection"), and after-receipt ("after-receipt").
 */
export function isPactRecordingLaneKey(key: string): boolean {
  if (!key.startsWith("[")) return false;
  try {
    const parsed = JSON.parse(key) as unknown;
    return Array.isArray(parsed)
      && parsed.length === 2
      && typeof parsed[0] === "string"
      && parsed[0].length > 0
      && typeof parsed[1] === "string"
      && parsed[1].length > 0;
  } catch {
    return false;
  }
}

const DEFAULT_OUTAGE_THRESHOLD = 3;
const DEFAULT_COOLDOWN_MS = 5_000;
const DEFAULT_MAX_COOLDOWN_MS = 30_000;
const DEFAULT_MAX_INVALID_EVENT_ATTEMPTS = 5;
const DEFAULT_LAG_ALERT_THRESHOLD = 500;
const DEFAULT_LAG_ALERT_DURATION_MS = 60_000;
const DEFAULT_LAG_ALERT_COOLDOWN_MS = 300_000;
const defaultMonotonicNow = (): number => performance.now();

const SAFE_TOKEN_RE = /^[A-Za-z0-9._:-]{1,128}$/;

export type RecordingFailureReason =
  | "timeout"
  | "child_exit"
  | "spawn_failed"
  | "invalid_result"
  | "invalid_event"
  | "backpressure"
  | "owner_lost"
  | "writer_unavailable"
  | "hotcache_full"
  | "recorder_failed";

export type RecordingFailureDisposition = "rejected_before_commit" | "commit_unknown";

export interface RecordedTurnNotification {
  agentId: string;
  sessionId: string;
  helperId?: string;
  step?: number;
  stepId?: string;
  turnId?: string;
  clientMessageId?: string;
  complete: boolean;
  expectedPieces?: number | null;
  recordedPieces?: number | null;
  missingPieces: number[];
  dropped: boolean;
  reason: string;
}

export interface HookRecordingOptions extends HotCacheDispatcherLimits {
  /** Consecutive writer failures before entering per-lane backoff (or shared outage when certified). Default: 3. */
  outageThreshold?: number;
  /** Initial cooldown window in milliseconds. Default: 5000. */
  cooldownMs?: number;
  /** Maximum bounded exponential backoff cooldown in milliseconds. Default: 30000. */
  maxCooldownMs?: number;
  /** Injectable monotonic millisecond clock for deterministic cooldown testing. Default: performance.now. */
  now?: () => number;
  /** Optional per-lane batch writer. Enables per-lane coalescing and batched commits when provided. */
  recordBatch?: (events: unknown[], checkpoint?: string) => Promise<void>;
  /** Optional shared HotCacheStore (rotated 64 MiB x 16 WAL SQLite chunks). */
  hotCacheStore?: HotCacheStore;
  /** Optional consumer ID registered on hotCacheStore. Default: "pact-recorder". */
  consumerId?: string;
  /** Lag threshold (events behind head) that triggers sustained-lag degradation alerts. Default: 500. */
  lagAlertThreshold?: number;
  /** Sustained duration (ms) above lagAlertThreshold before emitting recording.lag.degraded. Default: 60000. */
  lagAlertDurationMs?: number;
  /** Cooldown (ms) between repeated recording.lag.degraded alerts while lag stays high. Default: 300000. */
  lagAlertCooldownMs?: number;
  /** Optional lane selector when sharing one HotCacheStore with non-PACT consumers. */
  laneFilter?: (laneKey: string) => boolean;
  /** Override durable consumer mode (defaults to true for on-disk HotCacheStore). */
  durableMode?: boolean;
  /** Minimum per-lane retry cooldown in ms after durable write failure. Default: 25. */
  minRetryDelayMs?: number;
  /** Maximum consecutive deterministic invalid_request rejections before quarantining a poison event. Default: 5. */
  maxInvalidEventAttempts?: number;
  /** Optional post-commit transcript notification hook. Defaults to gatewayPushEvents.publishTranscriptUpdated. */
  onCommitted?: (event: { agentId: string; sessionId: string; seq: number }) => void;
  /** Optional post-commit `turn_end` callback (e.g. notifying Core `live.turn_recorded`). */
  onTurnEndCommitted?: (turn: RecordedTurnNotification) => void | Promise<void>;
}

interface DiagnosticMeta {
  eventKind: string;
  sessionId: string;
  agentId: string;
  invocationId: string;
}

const UNKNOWN_META: DiagnosticMeta = {
  eventKind: "unknown",
  sessionId: "unknown",
  agentId: "unknown",
  invocationId: "unknown",
};

function safeToken(value: unknown): string {
  return typeof value === "string" && SAFE_TOKEN_RE.test(value) ? value : "unknown";
}

function safeEventKind(value: unknown): string {
  return typeof value === "string" && ALLOWED_EVENT_KINDS.has(value) ? value : "unknown";
}

/** Extract strictly allowlisted metadata without ever reading or retaining event data/bodies. */
function extractDiagnosticMeta(raw: unknown): DiagnosticMeta {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) return UNKNOWN_META;
  const record = raw as Record<string, unknown>;
  const binding = record.binding && typeof record.binding === "object" && !Array.isArray(record.binding)
    ? (record.binding as Record<string, unknown>) : undefined;
  const doc = record.document && typeof record.document === "object" && !Array.isArray(record.document)
    ? (record.document as Record<string, unknown>) : undefined;
  return {
    eventKind: safeEventKind(doc?.kind),
    sessionId: safeToken(binding?.sessionId),
    agentId: safeToken(binding?.agentId),
    invocationId: safeToken(record.invocationId),
  };
}

interface ClassifiedWriterFailure {
  reason: RecordingFailureReason;
  disposition: RecordingFailureDisposition;
  statusError: string;
  /** Whether this failure counts toward lane/shared consecutive failure backoff. */
  countsTowardBackoff: boolean;
  /** True only when this failure independently proves a shared worker/infrastructure outage (e.g. spawn failure). */
  sharedFaultEvidence: boolean;
}

function classifyWriterError(error: unknown): ClassifiedWriterFailure {
  if (error instanceof RecordingError && error.code === "recording_root_owner_lost") {
    return {
      reason: "owner_lost",
      disposition: "rejected_before_commit",
      statusError: "agent_hook_owner_lost",
      countsTowardBackoff: false,
      sharedFaultEvidence: false,
    };
  }
  if (error instanceof ProcessingAdapterError) {
    if (error.reason === "spawn_failed") {
      return {
        reason: "spawn_failed",
        disposition: "rejected_before_commit",
        statusError: "recording_hook_spawn_failed",
        countsTowardBackoff: true,
        sharedFaultEvidence: true,
      };
    }
    if (error.reason === "timeout") {
      return {
        reason: "timeout",
        disposition: "commit_unknown",
        statusError: "recording_hook_timeout",
        countsTowardBackoff: true,
        sharedFaultEvidence: false,
      };
    }
    if (error.reason === "child_exit") {
      return {
        reason: "child_exit",
        disposition: "commit_unknown",
        statusError: "recording_hook_child_exit",
        countsTowardBackoff: true,
        sharedFaultEvidence: false,
      };
    }
    if (error.code === "backpressure" || error.reason === "backpressure") {
      return {
        reason: "backpressure",
        disposition: "rejected_before_commit",
        statusError: "recording_hook_backpressure",
        countsTowardBackoff: true,
        sharedFaultEvidence: false,
      };
    }
    if (error.code === "invalid_request" || error.reason === "invalid_request") {
      return {
        reason: "invalid_event",
        disposition: "rejected_before_commit",
        statusError: "recording_hook_invalid_event",
        countsTowardBackoff: true,
        sharedFaultEvidence: false,
      };
    }
    if (error.code === "invalid_result" || error.reason === "invalid_result"
      || error.code === "identity_mismatch" || error.code === "integrity_failure") {
      return {
        reason: "invalid_result",
        disposition: "commit_unknown",
        statusError: "recording_hook_invalid_result",
        countsTowardBackoff: true,
        sharedFaultEvidence: false,
      };
    }
    if (error.code === "unavailable" || error.reason === "writer_unavailable") {
      return {
        reason: "writer_unavailable",
        disposition: "commit_unknown",
        statusError: "recording_hook_writer_unavailable",
        countsTowardBackoff: true,
        sharedFaultEvidence: false,
      };
    }
  }
  return {
    reason: "recorder_failed",
    disposition: "commit_unknown",
    statusError: "recording_hook_failed",
    countsTowardBackoff: true,
    sharedFaultEvidence: false,
  };
}

interface CooldownWindow {
  until: number;
  durationMs: number;
}

function remainingCooldownMs(window: CooldownWindow | undefined, now: number, maxCooldownMs: number): number {
  if (!window) return 0;
  const remaining = window.until - now;
  if (!Number.isFinite(remaining) || remaining <= 0) return 0;
  return Math.min(remaining, window.durationMs, maxCooldownMs);
}

type RecordingLane = { state: "waiting" | "active" | "retryable"; error: string | null; invocation: string };
type LaneBackoff = { consecutiveFailures: number; window?: CooldownWindow };
type RecordingFault = { error: string };
type RecordingOutage = CooldownWindow & { reason: RecordingFailureReason; error: string };
type RecordingAdmission = {
  key: string;
  epoch: number;
  seq: number;
  fault: RecordingFault | undefined;
  meta: DiagnosticMeta;
  binding: { agentId: string; sessionId: string };
  lane: RecordingLane;
};

function makeServiceEpoch(): string {
  return `${Date.now().toString(16).padStart(12, "0")}_${randomBytes(4).toString("hex")}`;
}

/** Recorder-owned admission and completion health. RAM admission is not a commit. */
export class HookRecordingHealth {
  private readonly serviceEpoch = makeServiceEpoch();
  private admittedSeq = 0;
  private epoch = 0;
  private connected = false;
  private error = "agent_hook_disconnected";
  private stopped = false;
  private fault: RecordingFault | undefined;
  private outage: RecordingOutage | undefined;
  private consecutiveSharedFailures = 0;
  private readonly outageThreshold: number;
  private readonly cooldownMs: number;
  private readonly maxCooldownMs: number;
  private readonly maxInvalidEventAttempts: number;
  private readonly consumerId: string;
  private readonly lagAlertThreshold: number;
  private readonly lagAlertDurationMs: number;
  private readonly lagAlertCooldownMs: number;
  private lagHighSinceMs: number | undefined;
  private lagAlertActive = false;
  private lastLagAlertAtMs = 0;
  private readonly rawNow: () => number;
  private lastRawNow: number | undefined;
  private monotonicElapsed = 0;
  private readonly lanes = new Map<string, RecordingLane>();
  private readonly laneBackoff = new Map<string, LaneBackoff>();
  private readonly invalidEventAttempts = new Map<string, number>();
  private readonly reportedErrors = new WeakSet<object>();
  private readonly recordBatch?: (events: unknown[], checkpoint?: string) => Promise<void>;
  private readonly onCommitted: (event: { agentId: string; sessionId: string; seq: number }) => void;
  private readonly onTurnEndCommitted?: (turn: RecordedTurnNotification) => void | Promise<void>;
  private readonly committedTurns = new Map<string, {
    recordedBySeq: Map<number, string>;
    conflictingSeq: boolean;
    markedIncomplete: boolean;
    step?: number;
    stepId?: string;
    clientMessageId?: string;
  }>();
  private readonly cache: HotCacheLaneDispatcher<RecordingAdmission>;

  constructor(
    readonly gateway: string,
    private readonly record: (event: unknown) => Promise<void>,
    options: HookRecordingOptions = {},
  ) {
    this.outageThreshold = options.outageThreshold ?? DEFAULT_OUTAGE_THRESHOLD;
    this.cooldownMs = options.cooldownMs ?? DEFAULT_COOLDOWN_MS;
    this.maxCooldownMs = options.maxCooldownMs ?? Math.max(this.cooldownMs, DEFAULT_MAX_COOLDOWN_MS);
    this.maxInvalidEventAttempts = options.maxInvalidEventAttempts ?? DEFAULT_MAX_INVALID_EVENT_ATTEMPTS;
    this.consumerId = options.consumerId ?? "pact-recorder";
    this.lagAlertThreshold = options.lagAlertThreshold ?? DEFAULT_LAG_ALERT_THRESHOLD;
    this.lagAlertDurationMs = options.lagAlertDurationMs ?? DEFAULT_LAG_ALERT_DURATION_MS;
    this.lagAlertCooldownMs = options.lagAlertCooldownMs ?? DEFAULT_LAG_ALERT_COOLDOWN_MS;
    this.rawNow = options.now ?? defaultMonotonicNow;
    this.recordBatch = options.recordBatch;
    this.onCommitted = options.onCommitted ?? ((committed) => gatewayPushEvents.publishTranscriptUpdated(committed));
    this.onTurnEndCommitted = options.onTurnEndCommitted;
    if (!Number.isSafeInteger(this.outageThreshold) || this.outageThreshold < 1 || this.outageThreshold > 100
      || !Number.isSafeInteger(this.cooldownMs) || this.cooldownMs < 1 || this.cooldownMs > 300_000
      || !Number.isSafeInteger(this.maxCooldownMs) || this.maxCooldownMs < this.cooldownMs || this.maxCooldownMs > 300_000
      || !Number.isSafeInteger(this.maxInvalidEventAttempts) || this.maxInvalidEventAttempts < 1 || this.maxInvalidEventAttempts > 100) {
      throw new RecordingError("recording_hotcache_configuration_invalid");
    }
    this.cache = new HotCacheLaneDispatcher(
      (raw, admission) => this.commit(raw, admission),
      options,
      {
        laneKey: admission => admission.key,
        eventKind: admission => admission.meta.eventKind,
        invocationId: admission => admission.meta.invocationId,
        nextAttemptDelayMs: admission => this.entryDelayMs(admission.key),
        onAppended: (admission, rowSeq) => { admission.seq = rowSeq; },
        buildContext: (raw, row) => this.buildAdmissionFromRow(raw, row),
        now: () => this.monotonicNow(),
        ...(options.hotCacheStore ? { store: options.hotCacheStore } : {}),
        ...(options.consumerId ? { consumerId: options.consumerId } : {}),
        ...(options.laneFilter ? { laneFilter: options.laneFilter } : {}),
        ...(options.durableMode !== undefined ? { durableMode: options.durableMode } : {}),
        ...(options.minRetryDelayMs !== undefined ? { minRetryDelayMs: options.minRetryDelayMs } : {}),
        ...(this.recordBatch
          ? {
              writeBatch: (raws, admissions, checkpoint) => this.commitBatch(raws, admissions, checkpoint),
              shouldFlushImmediately: (admission: RecordingAdmission) => admission.meta.eventKind === "turn_end",
            }
          : {}),
      },
    );
  }

  /** Expose underlying SQLite HotCacheStore for sibling non-blocking consumers (outbound/history/after_receipt). */
  get hotCacheStore(): HotCacheStore {
    return this.cache.store;
  }

  /** Monotonic millisecond clock immune to backward wall-clock or injected-clock steps. */
  private monotonicNow(): number {
    const raw = this.rawNow();
    if (!Number.isFinite(raw)) return this.monotonicElapsed;
    if (this.lastRawNow === undefined) {
      this.lastRawNow = raw;
      return this.monotonicElapsed;
    }
    const delta = raw - this.lastRawNow;
    this.lastRawNow = raw;
    if (delta > 0) this.monotonicElapsed += delta;
    return this.monotonicElapsed;
  }

  private entryDelayMs(key: string): number {
    const now = this.monotonicNow();
    const sharedDelay = remainingCooldownMs(this.outage, now, this.maxCooldownMs);
    const laneDelay = remainingCooldownMs(this.laneBackoff.get(key)?.window, now, this.maxCooldownMs);
    return Math.max(sharedDelay, laneDelay);
  }

  private backoffDelayMs(failures: number): number {
    const exponent = Math.min(Math.max(0, failures - this.outageThreshold), 10);
    return Math.min(this.cooldownMs * (2 ** exponent), this.maxCooldownMs);
  }

  private logFailure(
    reason: RecordingFailureReason,
    disposition: RecordingFailureDisposition,
    meta: DiagnosticMeta = UNKNOWN_META,
  ): void {
    const invocation = meta.invocationId !== "unknown" ? ` invocation=${meta.invocationId}` : "";
    process.stderr.write(
      `[gateway:recording] reason=${reason} disposition=${disposition} kind=${meta.eventKind} session=${meta.sessionId} agent=${meta.agentId}${invocation}\n`,
    );
    emitGatewayLog({
      level: "error",
      event: "recording.write.fail",
      summary: `recording hook failure: ${reason} (${disposition})`,
      outcome: "fail",
      agent: meta.agentId !== "unknown" ? meta.agentId : undefined,
      session_id: meta.sessionId !== "unknown" ? meta.sessionId : undefined,
      error: {
        kind: "recording_hook_failure",
        code: `recording_hook_${reason}`,
        message: `${reason} (${disposition})`,
      },
      data: {
        reason,
        disposition,
        event_kind: meta.eventKind,
        invocation_id: meta.invocationId !== "unknown" ? meta.invocationId : undefined,
      },
    });
  }

  private setLane(key: string, lane: RecordingLane): void {
    if (!this.lanes.has(key) && this.lanes.size >= 512) this.lanes.delete(this.lanes.keys().next().value!);
    this.lanes.set(key, lane);
  }

  private setLaneBackoff(key: string, backoff: LaneBackoff): void {
    if (!this.laneBackoff.has(key) && this.laneBackoff.size >= 512) {
      this.laneBackoff.delete(this.laneBackoff.keys().next().value!);
    }
    this.laneBackoff.set(key, backoff);
  }

  ready(): void {
    this.epoch++;
    this.connected = true;
    this.fault = undefined;
    this.lanes.clear();
    this.laneBackoff.clear();
    this.invalidEventAttempts.clear();
  }

  report(error: unknown): void {
    if (error && typeof error === "object" && this.reportedErrors.has(error)) return;
    // Admission and callback failures do not invalidate a still-live socket.
    if (error instanceof ProcessingAdapterError) return; // already captured by admission/commit
    if (error instanceof RecordingError) {
      if (error.code === "recording_root_owner_lost") {
        this.logFailure("owner_lost", "rejected_before_commit");
        this.cache.halt();
        this.disconnected(new Error("agent_hook_owner_lost"));
        return;
      }
      if (error.code === "recording_hotcache_full") {
        this.logFailure("hotcache_full", "rejected_before_commit");
        this.fault = { error: "recording_hotcache_full" };
        return;
      }
      this.logFailure("recorder_failed", "commit_unknown");
      this.fault = { error: "recording_hook_failed" };
      return;
    }
    if (error instanceof Error && error.message === "agent_hook_backpressure") {
      this.logFailure("backpressure", "rejected_before_commit");
      this.fault = { error: "agent_hook_backpressure" };
      return;
    }
    this.disconnected(error);
  }

  disconnected(error: unknown): void {
    this.epoch++;
    this.connected = false;
    this.error = error instanceof Error && /^agent_hook_[a-z_]{1,60}$/.test(error.message)
      ? error.message : "agent_hook_unavailable";
  }

  stop(): void {
    this.stopped = true;
    this.epoch++;
  }

  status(binding: RecordingBinding): DirectRecordingHealth {
    if (binding.gateway !== this.gateway) throw new RecordingError("recording_binding_invalid", 400);
    if (this.stopped) return { binding, state: "stopped", error: null };
    if (!this.connected) return { binding, state: "unavailable", error: this.error };
    if (this.outage) return { binding, state: "unavailable", error: this.outage.error };
    if (this.fault) return { binding, state: "retryable", error: this.fault.error };
    const lane = this.lanes.get(laneKey(binding));
    return { binding, state: lane?.state ?? "waiting", error: lane?.error ?? null };
  }

  private admission(raw: unknown): RecordingAdmission {
    let request: ReturnType<typeof agentHookRequest>;
    try { request = agentHookRequest(raw, generation); }
    catch (error) {
      const meta = extractDiagnosticMeta(raw);
      this.logFailure("invalid_event", "rejected_before_commit", meta);
      if (!this.stopped && this.connected && meta.agentId !== "unknown" && meta.sessionId !== "unknown") {
        const key = laneKey({ gateway: this.gateway, agentId: meta.agentId, sessionId: meta.sessionId });
        this.setLane(key, { state: "retryable", error: "recording_hook_invalid_event", invocation: meta.invocationId });
      }
      if (error && typeof error === "object") this.reportedErrors.add(error);
      throw error;
    }
    if (this.stopped || !this.connected) throw new ProcessingAdapterError("unavailable", "writer_unavailable");
    const meta: DiagnosticMeta = {
      eventKind: safeEventKind(request.document.kind),
      sessionId: safeToken(request.binding.sessionId),
      agentId: safeToken(request.binding.agentId),
      invocationId: safeToken(request.invocationId),
    };
    return {
      key: laneKey({ gateway: this.gateway, ...request.binding }),
      epoch: this.epoch,
      seq: ++this.admittedSeq,
      fault: this.fault,
      meta,
      binding: { agentId: request.binding.agentId, sessionId: request.binding.sessionId },
      lane: { state: "waiting", error: null, invocation: request.invocationId },
    };
  }

  private admitted(admission: RecordingAdmission): void {
    const existing = this.lanes.get(admission.key);
    if (existing?.state === "retryable") {
      admission.lane.state = "retryable";
      admission.lane.error = existing.error;
    }
    this.setLane(admission.key, admission.lane);
  }

  /** Inspect HotCache lag for this recorder and emit structured alerts when sustained lag exceeds threshold. */
  checkLagAlert(): { lag: number; degraded: boolean } {
    const consumer = this.cache.store.consumerHealth(this.consumerId);
    const lag = consumer ? consumer.lag : this.buffered().events;
    const now = this.monotonicNow();
    if (lag > this.lagAlertThreshold) {
      if (this.lagHighSinceMs === undefined) {
        this.lagHighSinceMs = now;
      }
      const sustainedMs = now - this.lagHighSinceMs;
      const shouldEmit = sustainedMs >= this.lagAlertDurationMs
        && (!this.lagAlertActive || now - this.lastLagAlertAtMs >= this.lagAlertCooldownMs);
      if (shouldEmit) {
        this.lagAlertActive = true;
        this.lastLagAlertAtMs = now;
        process.stderr.write(
          `[gateway:recording] reason=sustained_lag consumer=${this.consumerId} lag=${lag} threshold=${this.lagAlertThreshold} sustained_ms=${Math.round(sustainedMs)}\n`,
        );
        emitGatewayLog({
          level: "error",
          event: "recording.lag.degraded",
          summary: `recording consumer ${this.consumerId} is ${lag} events behind for ${Math.round(sustainedMs / 1000)}s`,
          outcome: "fail",
          error: {
            kind: "recording_lag_degraded",
            code: "recording_lag_degraded",
            message: `lag ${lag} > ${this.lagAlertThreshold} for ${Math.round(sustainedMs)}ms`,
          },
          data: {
            consumer_id: this.consumerId,
            lag,
            threshold: this.lagAlertThreshold,
            sustained_ms: Math.round(sustainedMs),
            needs_attention: true,
          },
        });
      }
      return { lag, degraded: this.lagAlertActive };
    }
    if (this.lagAlertActive) {
      this.lagAlertActive = false;
      emitGatewayLog({
        level: "info",
        event: "recording.lag.recovered",
        summary: `recording consumer ${this.consumerId} lag recovered (lag=${lag})`,
        outcome: "ok",
        data: {
          consumer_id: this.consumerId,
          lag,
          threshold: this.lagAlertThreshold,
        },
      });
    }
    this.lagHighSinceMs = undefined;
    return { lag, degraded: false };
  }

  /** Literal synchronous return transfers RAM ownership, not native completion. */
  enqueue(raw: unknown): void {
    const admission = this.admission(raw);
    try { this.cache.enqueue(raw, admission); }
    catch (error) {
      if (error instanceof RecordingError && error.code === "recording_hotcache_full") {
        this.logFailure("hotcache_full", "rejected_before_commit", admission.meta);
        if (!this.stopped && this.connected) {
          // Refusal changes the banner, not ownership of an admitted write.
          // Its completion can still report recovery (or a writer failure).
          const lane = this.lanes.get(admission.key) ?? admission.lane;
          lane.state = "retryable";
          lane.error = "recording_hotcache_full";
          this.setLane(admission.key, lane);
        }
        this.reportedErrors.add(error);
      } else {
        this.report(error);
        if (error && typeof error === "object") this.reportedErrors.add(error);
      }
      throw error;
    }
    this.admitted(admission);
    this.checkLagAlert();
  }

  private buildAdmissionFromRow(raw: unknown, row: HotCacheEventRow): RecordingAdmission | null {
    try {
      const request = agentHookRequest(raw, generation);
      const meta: DiagnosticMeta = {
        eventKind: safeEventKind(request.document.kind),
        sessionId: safeToken(request.binding.sessionId),
        agentId: safeToken(request.binding.agentId),
        invocationId: safeToken(request.invocationId),
      };
      const admission: RecordingAdmission = {
        key: laneKey({ gateway: this.gateway, ...request.binding }),
        epoch: this.epoch,
        seq: row.seq,
        fault: this.fault,
        meta,
        binding: { agentId: request.binding.agentId, sessionId: request.binding.sessionId },
        lane: { state: "waiting", error: null, invocation: request.invocationId },
      };
      this.admitted(admission);
      return admission;
    } catch (error) {
      const meta = extractDiagnosticMeta(raw);
      emitGatewayLog({
        level: "warn",
        event: "recording.recovery.invalid_row",
        summary: `skipped invalid HotCache recovery row seq=${row.seq}: ${error instanceof Error ? error.message : String(error)}`,
        outcome: "fail",
        agent: meta.agentId !== "unknown" ? meta.agentId : undefined,
        session_id: meta.sessionId !== "unknown" ? meta.sessionId : undefined,
        data: {
          seq: row.seq,
          event_kind: meta.eventKind,
          invocation_id: meta.invocationId !== "unknown" ? meta.invocationId : undefined,
        },
      });
      return null;
    }
  }

  /** Recover any uncommitted rows surviving in HotCacheStore across a Gateway restart. */
  resumePending(): number {
    return this.cache.resumePending((raw, row) => this.buildAdmissionFromRow(raw, row));
  }

  buffered(): { events: number; bytes: number } { return this.cache.snapshot(); }
  drain(): Promise<void> { return this.cache.drain(); }
  close(closeWriter: (mode: WorkerCloseMode) => Promise<void>, timeoutMs?: number): Promise<void> {
    this.stop();
    return this.cache.close(closeWriter, timeoutMs);
  }

  async handle(raw: unknown): Promise<void> {
    const admission = this.admission(raw);
    this.admitted(admission);
    await this.commit(raw, admission);
  }

  private isInvalidRequestError(error: unknown): boolean {
    return error instanceof ProcessingAdapterError
      && (error.code === "invalid_request" || error.reason === "invalid_request");
  }

  private maybeQuarantinePoisonEvent(admission: RecordingAdmission): boolean {
    const invKey = `${admission.key}|${admission.meta.invocationId}`;
    const attempts = (this.invalidEventAttempts.get(invKey) ?? 0) + 1;
    if (attempts < this.maxInvalidEventAttempts) {
      if (!this.invalidEventAttempts.has(invKey) && this.invalidEventAttempts.size >= 512) {
        this.invalidEventAttempts.delete(this.invalidEventAttempts.keys().next().value!);
      }
      this.invalidEventAttempts.set(invKey, attempts);
      return false;
    }
    this.invalidEventAttempts.delete(invKey);
    this.laneBackoff.delete(admission.key);
    const meta = admission.meta;
    const invocation = meta.invocationId !== "unknown" ? ` invocation=${meta.invocationId}` : "";
    process.stderr.write(
      `[gateway:recording] reason=poison_quarantined disposition=rejected_before_commit kind=${meta.eventKind} session=${meta.sessionId} agent=${meta.agentId}${invocation} attempts=${attempts}\n`,
    );
    emitGatewayLog({
      level: "error",
      event: "recording.poison.quarantined",
      summary: `quarantined permanently invalid recording event after ${attempts} rejected_before_commit attempts`,
      outcome: "fail",
      agent: meta.agentId !== "unknown" ? meta.agentId : undefined,
      session_id: meta.sessionId !== "unknown" ? meta.sessionId : undefined,
      error: {
        kind: "recording_hook_failure",
        code: "recording_hook_poison_quarantined",
        message: `invalid_event quarantined after ${attempts} attempts`,
      },
      data: {
        reason: "invalid_event",
        disposition: "rejected_before_commit",
        event_kind: meta.eventKind,
        invocation_id: meta.invocationId !== "unknown" ? meta.invocationId : undefined,
        attempts,
        needs_attention: true,
      },
    });
    return true;
  }

  private notifyCommittedTurnEnds(raws: unknown[], fallbackBinding: { agentId: string; sessionId: string }): void {
    const callback = this.onTurnEndCommitted;
    if (!callback) return;
    const strField = (obj: Record<string, unknown>, ...keys: string[]): string | undefined => {
      for (const k of keys) {
        const v = obj[k];
        if (typeof v === "string" && v.trim().length > 0) return v.trim();
      }
      return undefined;
    };
    const numField = (obj: Record<string, unknown>, ...keys: string[]): number | undefined => {
      for (const k of keys) {
        const v = obj[k];
        if (typeof v === "number" && Number.isSafeInteger(v) && v >= 0) return v;
      }
      return undefined;
    };
    for (const raw of raws) {
      if (!raw || typeof raw !== "object") continue;
      const rec = raw as Record<string, unknown>;
      const doc = rec.document && typeof rec.document === "object"
        ? (rec.document as Record<string, unknown>)
        : rec;
      const kind = typeof doc.kind === "string" ? doc.kind : "";
      if (!kind) continue;
      const data = doc.data && typeof doc.data === "object"
        ? (doc.data as Record<string, unknown>)
        : {};
      const rawBinding = rec.binding && typeof rec.binding === "object"
        ? (rec.binding as Record<string, unknown>)
        : undefined;
      const agentId = (rawBinding && strField(rawBinding, "agentId")) ?? fallbackBinding.agentId;
      const sessionId = (rawBinding && strField(rawBinding, "sessionId")) ?? fallbackBinding.sessionId;
      const helperId = strField(data, "helperId", "helper_id");
      const turnId = strField(data, "turnId", "turn_id");
      const step = numField(data, "stepNumber", "step_number", "step");
      const stepId = strField(data, "stepId", "step_id");
      const clientMessageId = strField(data, "clientMessageId", "client_message_id");
      const pieceSeq = numField(data, "pieceSeq", "piece_seq");
      const pieceCount = numField(data, "pieceCount", "piece_count");
      const isAfterEndNotice = data.lateAfterEnd === true || data.scopedAfterEnd === true;
      const markedIncomplete =
        data.incomplete === true ||
        data.incompleteContinuation === true ||
        data.dropped === true;

      if (!turnId) {
        if (kind === "turn_end") {
          const note: RecordedTurnNotification = {
            agentId,
            sessionId,
            ...(helperId !== undefined ? { helperId } : {}),
            ...(step !== undefined ? { step } : {}),
            ...(stepId !== undefined ? { stepId } : {}),
            ...(clientMessageId !== undefined ? { clientMessageId } : {}),
            complete: false,
            expectedPieces: null,
            recordedPieces: null,
            missingPieces: [],
            dropped: false,
            reason: "legacy_no_turn_id",
          };
          this.dispatchTurnRecordedCallback(callback, note, agentId, sessionId);
        }
        continue;
      }

      if (isAfterEndNotice) {
        continue;
      }

      let tracked = this.committedTurns.get(turnId);
      if (!tracked) {
        if (this.committedTurns.size >= 512) {
          this.committedTurns.delete(this.committedTurns.keys().next().value!);
        }
        tracked = {
          recordedBySeq: new Map<number, string>(),
          conflictingSeq: false,
          markedIncomplete: false,
        };
        this.committedTurns.set(turnId, tracked);
      }
      if (markedIncomplete) tracked.markedIncomplete = true;
      if (step !== undefined) {
        tracked.step = tracked.step !== undefined ? Math.max(tracked.step, step) : step;
      }
      if (stepId !== undefined) tracked.stepId = stepId;
      if (clientMessageId !== undefined) tracked.clientMessageId = clientMessageId;

      if (pieceSeq !== undefined && pieceSeq >= 1) {
        const sortedData: Record<string, unknown> = {};
        for (const k of Object.keys(data).sort()) {
          sortedData[k] = data[k];
        }
        const fp = JSON.stringify({ k: kind, d: sortedData });
        const existingFp = tracked.recordedBySeq.get(pieceSeq);
        if (existingFp !== undefined && existingFp !== fp) {
          tracked.conflictingSeq = true;
        } else if (existingFp === undefined) {
          tracked.recordedBySeq.set(pieceSeq, fp);
        }
      }

      if (kind === "turn_end") {
        this.committedTurns.delete(turnId);
        const expected =
          pieceCount !== undefined && pieceCount >= 1 && pieceSeq === pieceCount
            ? pieceCount
            : null;
        const missingPieces: number[] = [];
        let missingTotal = 0;
        let hasOutOfRange = false;
        if (expected !== null) {
          for (let k = 1; k <= expected; k += 1) {
            if (!tracked.recordedBySeq.has(k)) {
              missingTotal += 1;
              if (missingPieces.length < 128) missingPieces.push(k);
            }
          }
          for (const seq of tracked.recordedBySeq.keys()) {
            if (seq < 1 || seq > expected) {
              hasOutOfRange = true;
              break;
            }
          }
        }
        const complete =
          expected !== null &&
          !tracked.markedIncomplete &&
          !tracked.conflictingSeq &&
          !hasOutOfRange &&
          missingTotal === 0;
        const reason = complete
          ? "complete"
          : tracked.conflictingSeq
            ? "conflicting_piece_seq"
            : expected === null || tracked.markedIncomplete || hasOutOfRange
              ? "incomplete_turn"
              : "missing_pieces";
        const note: RecordedTurnNotification = {
          agentId,
          sessionId,
          ...(helperId !== undefined ? { helperId } : {}),
          ...(tracked.step !== undefined ? { step: tracked.step } : {}),
          ...(tracked.stepId !== undefined ? { stepId: tracked.stepId } : {}),
          turnId,
          ...(tracked.clientMessageId !== undefined ? { clientMessageId: tracked.clientMessageId } : {}),
          complete,
          expectedPieces: expected,
          recordedPieces: tracked.recordedBySeq.size,
          missingPieces,
          dropped: false,
          reason,
        };
        this.dispatchTurnRecordedCallback(callback, note, agentId, sessionId);
      }
    }
  }

  private dispatchTurnRecordedCallback(
    callback: (turn: RecordedTurnNotification) => void | Promise<void>,
    note: RecordedTurnNotification,
    agentId: string,
    sessionId: string,
  ): void {
    try {
      const maybePromise = callback(note);
      if (maybePromise && typeof (maybePromise as Promise<void>).catch === "function") {
        void (maybePromise as Promise<void>).catch((err: unknown) => {
          emitGatewayLog({
            level: "warn",
            event: "recording.turn_recorded.notify_failed",
            summary: `live.turn_recorded notification failed: ${err instanceof Error ? err.message : String(err)}`,
            outcome: "fail",
            agent: agentId,
            session_id: sessionId,
          });
        });
      }
    } catch (err) {
      emitGatewayLog({
        level: "warn",
        event: "recording.turn_recorded.notify_failed",
        summary: `live.turn_recorded notification threw: ${err instanceof Error ? err.message : String(err)}`,
        outcome: "fail",
        agent: agentId,
        session_id: sessionId,
      });
    }
  }

  private async commitBatch(raws: unknown[], admissions: RecordingAdmission[], checkpoint?: string): Promise<void> {
    const last = admissions[admissions.length - 1]!;
    let batchSeq = last.seq;
    for (const admission of admissions) {
      if (admission.seq > batchSeq) batchSeq = admission.seq;
    }
    if (checkpoint) {
      try {
        const parsed = JSON.parse(checkpoint) as { seq?: unknown };
        if (typeof parsed?.seq === "number" && Number.isSafeInteger(parsed.seq) && parsed.seq > batchSeq) {
          batchSeq = parsed.seq;
        }
      } catch {
        // Non-JSON custom checkpoints fall back to admission seqs.
      }
    }
    const effectiveCheckpoint = checkpoint ?? JSON.stringify({ hotcache_epoch: this.serviceEpoch, seq: batchSeq });
    const committedAdmission = batchSeq === last.seq ? last : { ...last, seq: batchSeq };
    try {
      await this.commitWith(() => this.recordBatch!(raws, effectiveCheckpoint), committedAdmission);
      for (const admission of admissions) {
        this.invalidEventAttempts.delete(`${admission.key}|${admission.meta.invocationId}`);
      }
      this.notifyCommittedTurnEnds(raws, committedAdmission.binding);
    } catch (error) {
      if (!this.isInvalidRequestError(error)) throw error;
      if (raws.length > 1) {
        // Isolate deterministic invalid_request failures in multi-event batches so valid sibling
        // events commit cleanly instead of being head-of-line blocked by one poison event.
        let firstFailure: unknown;
        for (let i = 0; i < raws.length; i++) {
          try {
            await this.commit(raws[i]!, admissions[i]!);
          } catch (itemError) {
            if (firstFailure === undefined) firstFailure = itemError;
            if (!this.isInvalidRequestError(itemError)) throw itemError;
          }
        }
        if (firstFailure !== undefined) throw firstFailure;
        return;
      }
      if (this.maybeQuarantinePoisonEvent(admissions[0]!)) return;
      throw error;
    }
  }

  private async commit(raw: unknown, admission: RecordingAdmission): Promise<void> {
    try {
      await this.commitWith(() => this.record(raw), admission);
      this.invalidEventAttempts.delete(`${admission.key}|${admission.meta.invocationId}`);
      this.notifyCommittedTurnEnds([raw], admission.binding);
    } catch (error) {
      if (this.isInvalidRequestError(error) && this.maybeQuarantinePoisonEvent(admission)) {
        return;
      }
      throw error;
    }
  }

  private async commitWith(
    write: () => Promise<void>,
    { key, epoch, fault, meta, lane, seq, binding }: RecordingAdmission,
  ): Promise<void> {
    const startedAt = Date.now();
    try {
      await write();
      const durationMs = Date.now() - startedAt;
      const lag = this.cache.snapshot().events;
      emitGatewayLog({
        level: "info",
        component: "gateway",
        event: "recording.write.ok",
        summary: `recording write committed (${meta.eventKind}, ${durationMs}ms, lag=${lag})`,
        outcome: "ok",
        trace_id: currentTraceId() ?? mintTraceId(),
        agent: meta.agentId !== "unknown" ? meta.agentId : undefined,
        session_id: meta.sessionId !== "unknown" ? meta.sessionId : undefined,
        duration_ms: durationMs,
        data: {
          event_kind: meta.eventKind,
          seq,
          lag,
          invocation_id: meta.invocationId !== "unknown" ? meta.invocationId : undefined,
        },
      });
      // Any verified commit proves the shared writer is alive; clear shared outage and this lane's backoff.
      this.consecutiveSharedFailures = 0;
      this.outage = undefined;
      this.laneBackoff.delete(key);
      if (!this.stopped && epoch === this.epoch && this.lanes.get(key) === lane) {
        lane.state = "active";
        lane.error = null;
        if (this.fault === fault) this.fault = undefined;
      }
    } catch (error) {
      const classified = classifyWriterError(error);
      this.logFailure(classified.reason, classified.disposition, meta);
      if (classified.reason === "owner_lost") {
        this.cache.halt();
        this.disconnected(new Error("agent_hook_owner_lost"));
      } else {
        if (!this.stopped && epoch === this.epoch && this.lanes.get(key) === lane) {
          lane.state = "retryable";
          lane.error = classified.statusError;
        }
        if (classified.countsTowardBackoff) {
          const now = this.monotonicNow();
          // 1. Always apply bounded monotonic backoff to the affected lane alone.
          const previousLane = this.laneBackoff.get(key);
          const laneFailures = (previousLane?.consecutiveFailures ?? 0) + 1;
          const nextLaneBackoff: LaneBackoff = { consecutiveFailures: laneFailures };
          if (laneFailures >= this.outageThreshold) {
            const delay = this.backoffDelayMs(laneFailures);
            nextLaneBackoff.window = { until: now + delay, durationMs: delay };
          }
          this.setLaneBackoff(key, nextLaneBackoff);

          // 2. Certify a service-wide outage ONLY on genuine pre-acceptance shared-infrastructure
          //    evidence (spawn_failed before a child exists). Lane diversity and ambiguous
          //    post-write/callback failures never certify a shared outage.
          if (classified.sharedFaultEvidence) {
            this.consecutiveSharedFailures++;
            if (this.consecutiveSharedFailures >= this.outageThreshold) {
              const delay = this.backoffDelayMs(this.consecutiveSharedFailures);
              this.outage = {
                reason: classified.reason,
                error: classified.statusError,
                until: now + delay,
                durationMs: delay,
              };
            }
          } else {
            this.consecutiveSharedFailures = 0;
          }
        }
      }
      if (error && typeof error === "object") this.reportedErrors.add(error);
      throw error;
    }
    try {
      this.onCommitted({
        agentId: binding.agentId,
        sessionId: binding.sessionId,
        seq,
      });
    } catch (observerError) {
      // Post-commit observer errors must never fail the commit or look like writer storage faults,
      // but they must still be surfaced structurally rather than silently swallowed.
      emitGatewayLog({
        level: "warn",
        event: "recording.observer.failed",
        summary: `post-commit recording observer failed: ${observerError instanceof Error ? observerError.message : String(observerError)}`,
        outcome: "fail",
        agent: binding.agentId,
        session_id: binding.sessionId,
        data: { seq },
      });
    }
    this.checkLagAlert();
  }
}

export function resolveHookRunnerDaemonIpcEndpoint(
  env: NodeJS.ProcessEnv = globalThis.process.env,
  explicit?: string,
): string {
  const override = explicit?.trim();
  if (override) return override;
  const fromEnv = env.NEXUS_DAEMON_IPC_ENDPOINT?.trim();
  if (fromEnv) return fromEnv;
  return join(resolveNexusHome(env), "daemon-ipc-endpoint.json");
}

export function isDaemonOwnedRecorder(env: NodeJS.ProcessEnv = globalThis.process.env): boolean {
  return env.NEXUS_DAEMON_PACT_RECORDER?.trim() === "1";
}

function isOwnedByDaemonError(error: unknown): boolean {
  if (!error || typeof error !== "object") return false;
  const code = (error as { code?: unknown }).code;
  if (code === "agent_hook_owned_by_daemon") return true;
  return error instanceof Error && error.message === "agent_hook_owned_by_daemon";
}

/**
 * Read-only Gateway recording service used when the Nexus daemon itself owns PACT writing.
 * Never acquires `.gateway-owner.fence`, never spawns `hook-runner`, never registers a
 * HotCacheStore consumer, and never claims `agent.output` via `registerAgentHook`.
 */
export async function createReadOnlyHookRecordingService(
  config: RecordingConfig,
  gateway: string,
): Promise<RecordingReader & { stop(): Promise<void> }> {
  const reader = await createDirectRecordingReader(
    deriveVerifiedRecordingConfig(config, { gatewayUrl: gateway }),
    { identity: "nexus-agent-hook", generation },
    (binding) => {
      if (binding.gateway !== gateway) throw new RecordingError("recording_binding_invalid", 400);
      return { binding, state: "waiting", error: null };
    },
    { mode: "hook", maxReaders: 4 },
  );
  let stopping: Promise<void> | undefined;
  return {
    gateway,
    status: (binding) => reader.status(binding),
    history: (binding, query, signal) => reader.history(binding, query, signal),
    stop: () => stopping ??= reader.close(),
  };
}

/**
 * Probe `agent.output` ownership on the live daemon stream BEFORE touching `.gateway-owner.fence`,
 * `HotCacheStore`, or `hook-runner`. Never deadlocks on old/unreachable daemons: any non-daemon-owned
 * error/timeout falls through to the existing old-Nexus path.
 */
export async function probeAgentHookOwnership(
  connection: DaemonPushConnection,
  timeoutMs = 1_500,
): Promise<
  | { kind: "owned_by_daemon" }
  | { kind: "probe_unavailable"; code: string }
  | {
      kind: "available";
      isOwnedByDaemon(): boolean;
      registerAgentHook?: NonNullable<DaemonPushConnection["registerAgentHook"]>;
      release(): void;
    }
> {
  if (!connection.registerAgentHook) {
    return { kind: "available", isOwnedByDaemon: () => false, release: () => {} };
  }
  let earlyErrors: unknown[] = [];
  let readyFired = false;
  let ownedAfterResolve = false;
  let resolved = false;
  let timer: ReturnType<typeof setTimeout> | undefined;
  let resolveProbe!: (owned: boolean) => void;
  const probeDone = new Promise<boolean>((resolve) => {
    resolveProbe = (owned) => {
      if (resolved) return;
      resolved = true;
      if (timer) { clearTimeout(timer); timer = undefined; }
      resolve(owned);
    };
  });
  let detach: (() => void) | undefined;
  try {
    detach = connection.registerAgentHook(
      // Discard non-recording `"probe"` (`observeOnly` + `probeOwner`) events synchronously
      // so SQLite owns them and the relay's pending slots are released immediately.
      () => undefined,
      (error) => {
        if (isOwnedByDaemonError(error)) {
          if (!resolved) {
            resolveProbe(true);
            return;
          }
          ownedAfterResolve = true;
          earlyErrors.push(error);
          return;
        }
        const isRenegotiateDisconnect =
          error instanceof Error && error.message === "agent_hook_disconnected";
        earlyErrors.push(error);
        // Connected relays emit `agent_hook_disconnected` while renegotiating our own
        // `registerAgentHook` hello. Keep waiting for the replacement handshake to report
        // either `agent_hook_owned_by_daemon` or `agent.hook.ready` (or timeout).
        if (!readyFired && !isRenegotiateDisconnect) {
          resolveProbe(false);
        }
      },
      () => {
        readyFired = true;
        // Discard pre-ready renegotiation disconnects once the replacement socket is ready.
        earlyErrors = earlyErrors.filter(isOwnedByDaemonError);
        resolveProbe(false);
      },
      "probe",
    );
  } catch (error) {
    // Busy/invalid shared relay slot gives zero ownership proof — never proceed to the fence.
    const code = error instanceof Error && error.message ? error.message : "agent_hook_probe_unavailable";
    return { kind: "probe_unavailable", code };
  }
  timer = setTimeout(() => resolveProbe(false), timeoutMs);
  timer.unref?.();
  const ownedByDaemon = await probeDone;
  if (ownedByDaemon) {
    detach?.();
    detach = undefined;
    return { kind: "owned_by_daemon" };
  }
  return {
    kind: "available",
    isOwnedByDaemon: () => ownedAfterResolve,
    registerAgentHook: (onEvent, onError, onReady = () => {}) => {
      const pendingErrors = earlyErrors;
      earlyErrors = [];
      if (ownedAfterResolve) {
        detach?.();
        detach = undefined;
        for (const err of pendingErrors.filter(isOwnedByDaemonError)) onError(err);
        return () => {};
      }
      // Detach the non-recording `"observer"` probe and upgrade to `"recorder"` only now
      // that fence, hook-runner, health, and reader are all ready.
      detach?.();
      detach = undefined;
      return connection.registerAgentHook!(onEvent, onError, onReady, "recorder");
    },
    release: () => {
      detach?.();
      detach = undefined;
    },
  };
}

export async function createHookRecordingService(
  config: RecordingConfig,
  gateway: string,
  connection: DaemonPushConnection,
  options: {
    hotCacheStore?: HotCacheStore;
    cursorStore?: HotCacheCursorStore;
    maxBatchSize?: number;
    flushIntervalMs?: number;
    minRetryDelayMs?: number;
    daemonIpcEndpoint?: string;
    onOwnedByDaemon?: () => void;
    registerAgentHookOverride?: NonNullable<DaemonPushConnection["registerAgentHook"]>;
  } = {},
): Promise<RecordingReader & { hotCache: HotCacheStore; stop(): Promise<void> }> {
  const registerAgentHook = options.registerAgentHookOverride ?? connection.registerAgentHook?.bind(connection);
  if (!registerAgentHook) throw new RecordingError("recording_hook_transport_unavailable");
  const owner = await acquireRecordingRoot(config.root, gateway, config.python, undefined, config.binary, config);
  const ownsHotCache = !options.hotCacheStore;
  let hotCache: HotCacheStore | undefined = options.hotCacheStore;
  let process: AgentEventHook | undefined;
  let health: HookRecordingHealth | undefined;
  let detach: (() => void) | undefined;
  let reader: Awaited<ReturnType<typeof createDirectRecordingReader>> | undefined;
  let stopping: Promise<void> | undefined;
  const stop = () => stopping ??= (async () => {
    health?.stop(); detach?.(); detach = undefined;
    // Spec §7 shutdown order: stop intake -> drain/flush PACT batch -> flush/release consumer
    // (closing HotCacheStore ONLY when owned standalone; never close the shared Gateway store)
    // -> close reader & release root.
    const results = await Promise.allSettled([
      health && process ? health.close(mode => process!.close(mode)) : process?.close("cancel"),
      reader?.close(),
    ]);
    const failed = results.find(result => result.status === "rejected");
    const hasUnflushedWork = failed !== undefined || (health ? health.buffered().events > 0 : false);
    let hotCacheCloseError: unknown;
    try {
      if (ownsHotCache) {
        await hotCache?.close();
      } else if (hotCache && !hotCache.isClosed) {
        await hotCache.flushPersistence();
        const consumer = hotCache.consumerHealth("pact-recorder");
        const hasUncommittedLag = consumer !== null && consumer.lag > 0;
        // R1a: Retain durable inactive floor whenever stop failed/timed out or uncommitted rows remain,
        // distinguishing explicit clean retirement from failed/uncertain drain.
        hotCache.unregisterConsumer("pact-recorder", {
          retainPersistedFloor: hasUnflushedWork || hasUncommittedLag,
        });
      }
    } catch (error) {
      hotCacheCloseError = error;
      if (!ownsHotCache && hotCache && !hotCache.isClosed) {
        hotCache.unregisterConsumer("pact-recorder", { retainPersistedFloor: true });
      }
    } finally {
      await owner();
    }
    if (failed?.status === "rejected") {
      globalThis.process.stderr.write("[gateway:recording] recording_hotcache_unflushed\n");
      throw failed.reason;
    }
    if (hotCacheCloseError !== undefined) {
      throw hotCacheCloseError;
    }
  })();
  try {
    if (!hotCache) {
      hotCache = new HotCacheStore({
        rootDir: join(config.root, "hotcache"),
        ...(options.cursorStore ? { cursorStore: options.cursorStore } : {}),
      });
    }
    await hotCache.registerConsumer({
      id: "pact-recorder",
      blocking: false,
      lanes: isPactRecordingLaneKey,
    });
    const hookCommand = config.binary
      ? [config.binary, "hook-runner", "--root", config.root, "--gateway", gateway, "--generation", generation]
      : [config.python, "-I", "-m", "nexus_pact_recorder.hook_runner", "--root", config.root, "--gateway", gateway, "--generation", generation];
    const daemonIpcEndpoint = resolveHookRunnerDaemonIpcEndpoint(
      globalThis.process.env,
      options.daemonIpcEndpoint,
    );
    process = new AgentEventHook({
      command: hookCommand,
      generation,
      env: { NEXUS_DAEMON_IPC_ENDPOINT: daemonIpcEndpoint },
    });
    health = new HookRecordingHealth(
      gateway,
      event => {
        owner.assertHeld(); return process!.handle(event);
      },
      {
        hotCacheStore: hotCache,
        consumerId: "pact-recorder",
        laneFilter: isPactRecordingLaneKey,
        maxBatchSize: options.maxBatchSize ?? DEFAULT_BATCH_SIZE,
        maxBatchBytes: DEFAULT_BATCH_BYTES,
        flushIntervalMs: options.flushIntervalMs ?? DEFAULT_FLUSH_INTERVAL_MS,
        ...(options.minRetryDelayMs !== undefined ? { minRetryDelayMs: options.minRetryDelayMs } : {}),
        recordBatch: (events, checkpoint) => {
          owner.assertHeld();
          return events.length === 1
            ? process!.handle(events[0], checkpoint !== undefined ? { checkpoint } : undefined)
            : process!.handleBatch(events, checkpoint !== undefined ? { checkpoint } : undefined);
        },
        onTurnEndCommitted: (turn) =>
          callDaemonQuery(
            "live.turn_recorded",
            turn as unknown as Record<string, unknown>,
            GATEWAY_SERVICE_IPC_CALLER,
            { nexusHome: dirname(daemonIpcEndpoint), timeoutMs: 2_000 },
          ).then(() => undefined),
      },
    );
    reader = await createDirectRecordingReader(deriveVerifiedRecordingConfig(config, { gatewayUrl: gateway }),
      { identity: "nexus-agent-hook", generation }, binding => health!.status(binding), { mode: "hook", maxReaders: 4 });
    health.resumePending();
    let ownedByDaemonNotified = false;
    detach = registerAgentHook(
      event => health!.enqueue(event),
      error => {
        if (isOwnedByDaemonError(error) && options.onOwnedByDaemon) {
          if (!ownedByDaemonNotified) {
            ownedByDaemonNotified = true;
            health?.disconnected(new Error("agent_hook_owned_by_daemon"));
            queueMicrotask(() => options.onOwnedByDaemon?.());
          }
          return;
        }
        health!.report(error);
      },
      () => health!.ready(),
      "recorder",
    );
    void owner.lost.then(() => { health?.disconnected(new Error("agent_hook_owner_lost")); void stop().catch(() => undefined); });
    return { gateway, hotCache, status: binding => reader!.status(binding),
      history: (binding, query, signal) => reader!.history(binding, query, signal), stop };
  } catch (error) { await stop(); throw error; }
}

/** Default initial retry interval while waiting for the daemon stream endpoint manifest. */
const TRANSPORT_RETRY_BASE_MS = 250;
const TRANSPORT_RETRY_MAX_MS = 1_000;

/** Both packaged and headless Gateway select this attachment instead of SSE intake. */
export function attachGatewayHookRecording(server: Server,
  options: {
    env?: NodeJS.ProcessEnv;
    hotCacheStore?: HotCacheStore;
    cursorStore?: HotCacheCursorStore;
    db?: () => Promise<Client>;
    transportRetryMs?: number;
    probeTimeoutMs?: number;
  } = {}): { stop(): Promise<void> } {
  let stopped = false; let pending: Promise<void> = Promise.resolve();
  let service: { gateway: string; status(binding: RecordingBinding): Promise<unknown>; history(binding: RecordingBinding, query: import("./registry").HistoryQuery, signal?: AbortSignal): Promise<unknown>; stop(): Promise<void> } | undefined;
  let switchedToReadOnly = false;
  let retryTimer: ReturnType<typeof setTimeout> | undefined;
  let retryAttempt = 0;
  const owner = {}; const registry = recordingRegistry();
  const clearRetry = () => {
    if (retryTimer) { clearTimeout(retryTimer); retryTimer = undefined; }
  };
  const attachReadOnly = async (
    hookConfig: NonNullable<Awaited<ReturnType<typeof recordingConfig>>>,
    gateway: string,
    previous?: typeof service,
  ): Promise<void> => {
    if (previous) {
      await previous.stop().catch(() => undefined);
    }
    if (stopped || (registry.owner && registry.owner !== owner)) return;
    // The probe/writer slot is already free here: release GatewayHookService's recorder
    // reservation BEFORE reader creation so tool observation keeps working even if the
    // read-only hooks directory is missing or fails to open.
    void import("../hooks/service")
      .then((m) => {
        if (stopped || (registry.owner && registry.owner !== owner)) return;
        (m as { releaseGatewayRecorderAgentHookOwnership?: () => void }).releaseGatewayRecorderAgentHookOwnership?.();
      })
      .catch(() => undefined);
    const readOnly = await createReadOnlyHookRecordingService(hookConfig, gateway);
    if (stopped || (registry.owner && registry.owner !== owner)) {
      await readOnly.stop();
      return;
    }
    service = readOnly;
    delete registry.error;
    registry.reader = readOnly;
    process.stderr.write("[gateway:recording] daemon owns PACT recording; running read-only\n");
    emitGatewayLog({
      level: "info",
      component: "gateway.recording",
      event: "recording.readonly_daemon_owned",
      summary: "PACT recording is owned by Nexus daemon; Gateway running read-only",
      outcome: "ok",
    });
  };
  const attemptConnect = async (
    hookConfig: NonNullable<Awaited<ReturnType<typeof recordingConfig>>>,
    gateway: string,
    env: NodeJS.ProcessEnv,
  ): Promise<void> => {
    if (stopped || (registry.owner && registry.owner !== owner)) return;
    try {
      if (isDaemonOwnedRecorder(env)) {
        switchedToReadOnly = true;
        await attachReadOnly(hookConfig, gateway);
        return;
      }
      const connection = sharedDaemonPushConnector();
      if (!connection) {
        if (!registry.owner || registry.owner === owner) {
          Object.assign(registry, { owner, gateway, error: "recording_hook_transport_unavailable" });
        }
        if (retryAttempt === 0) {
          process.stderr.write("[gateway:recording] recording_hook_transport_unavailable (waiting for daemon stream endpoint)\n");
        }
        const baseMs = Math.max(10, options.transportRetryMs ?? TRANSPORT_RETRY_BASE_MS);
        const maxMs = Math.max(baseMs, TRANSPORT_RETRY_MAX_MS);
        const delay = Math.min(baseMs * (2 ** Math.min(retryAttempt, 2)), maxMs);
        retryAttempt += 1;
        clearRetry();
        if (!stopped) {
          retryTimer = setTimeout(() => {
            retryTimer = undefined;
            if (!stopped) pending = attemptConnect(hookConfig, gateway, env);
          }, delay);
          retryTimer.unref?.();
        }
        return;
      }
      const sharedHotCache = options.hotCacheStore ?? getGatewayHotCache();
      const cursorStore = options.cursorStore
        ?? new GatewayHotCacheCursorRepo(await (options.db ?? (() => getGatewayStore(env)))());
      if (stopped || (registry.owner && registry.owner !== owner)) return;
      const probe = await probeAgentHookOwnership(connection, options.probeTimeoutMs);
      if (stopped || (registry.owner && registry.owner !== owner)) {
        if (probe.kind === "available") probe.release();
        return;
      }
      if (probe.kind === "probe_unavailable") {
        // Shared relay slot is busy or unavailable: never touch hooks/ or .gateway-owner.fence
        // without ownership proof. Surface the error and retry cleanly.
        if (!registry.owner || registry.owner === owner) {
          Object.assign(registry, { owner, gateway, error: probe.code });
        }
        const baseMs = Math.max(10, options.transportRetryMs ?? TRANSPORT_RETRY_BASE_MS);
        const maxMs = Math.max(baseMs, TRANSPORT_RETRY_MAX_MS);
        const delay = Math.min(baseMs * (2 ** Math.min(retryAttempt, 2)), maxMs);
        retryAttempt += 1;
        clearRetry();
        if (!stopped && !switchedToReadOnly) {
          retryTimer = setTimeout(() => {
            retryTimer = undefined;
            if (!stopped && !switchedToReadOnly) pending = attemptConnect(hookConfig, gateway, env);
          }, delay);
          retryTimer.unref?.();
        }
        return;
      }
      if (probe.kind === "owned_by_daemon" || probe.isOwnedByDaemon()) {
        if (probe.kind === "available") probe.release();
        switchedToReadOnly = true;
        clearRetry();
        await attachReadOnly(hookConfig, gateway);
        return;
      }
      let probeReleased = false;
      const releaseProbe = () => {
        if (!probeReleased) {
          probeReleased = true;
          probe.release();
        }
      };
      let created: Awaited<ReturnType<typeof createHookRecordingService>>;
      try {
        // Only create `hooks/` for the legacy Gateway-owned writer path after ownership is confirmed.
        const writerBaseConfig = env.NEXUS_AGENT_OUTPUT_HOOK === undefined
          ? (await recordingConfig(env, { ensureSubdirs: ["hooks"] })) ?? hookConfig
          : hookConfig;
        const writerHookConfig = writerBaseConfig === hookConfig
          ? hookConfig
          : deriveVerifiedRecordingConfig(writerBaseConfig, {
              root: join(writerBaseConfig.root, "hooks"),
              gatewayUrl: gateway,
            });
        if (probe.isOwnedByDaemon() || stopped || switchedToReadOnly || (registry.owner && registry.owner !== owner)) {
          releaseProbe();
          if (probe.isOwnedByDaemon() && !stopped && !switchedToReadOnly && (!registry.owner || registry.owner === owner)) {
            switchedToReadOnly = true;
            clearRetry();
            await attachReadOnly(hookConfig, gateway);
          }
          return;
        }
        created = await createHookRecordingService(writerHookConfig, gateway, connection, {
          ...(sharedHotCache ? { hotCacheStore: sharedHotCache } : {}),
          cursorStore,
          daemonIpcEndpoint: resolveHookRunnerDaemonIpcEndpoint(env),
          ...(probe.registerAgentHook ? { registerAgentHookOverride: probe.registerAgentHook } : {}),
          onOwnedByDaemon: () => {
            if (stopped || switchedToReadOnly || (registry.owner && registry.owner !== owner)) return;
            switchedToReadOnly = true;
            clearRetry();
            const previous = service;
            service = undefined;
            pending = attachReadOnly(hookConfig, gateway, previous).catch((error) => {
              const code = error instanceof RecordingError ? error.code : "recording_hook_unavailable";
              if (!registry.owner || registry.owner === owner) Object.assign(registry, { owner, error: code });
              process.stderr.write(`[gateway:recording] ${code}\n`);
            });
          },
        });
        probeReleased = true;
      } catch (error) {
        releaseProbe();
        if (probe.isOwnedByDaemon() || isOwnedByDaemonError(error)) {
          if (!stopped && !switchedToReadOnly && (!registry.owner || registry.owner === owner)) {
            switchedToReadOnly = true;
            clearRetry();
            await attachReadOnly(hookConfig, gateway);
          }
          return;
        }
        throw error;
      }
      if (stopped || switchedToReadOnly || (registry.owner && registry.owner !== owner)) {
        await created.stop();
        return;
      }
      service = created;
      delete registry.error;
      registry.reader = created;
    } catch (error) {
      const code = error instanceof RecordingError ? error.code : "recording_hook_unavailable";
      if (!registry.owner || registry.owner === owner) Object.assign(registry, { owner, error: code });
      process.stderr.write(`[gateway:recording] ${code}\n`);
    }
  };
  const listening = () => { pending = (async () => {
    try {
      const env = options.env ?? process.env;
      const config = await recordingConfig(env, { ensureSubdirs: [] });
      if (stopped) return;
      if (!config) {
        const reason = recordingDisabledReason(env);
        process.stderr.write(`[gateway:recording] recording disabled (${reason}): check [recording] root in nexus.toml and the installed recorder\n`);
        emitGatewayLog({
          level: "warn",
          component: "gateway.recording",
          event: "recording.disabled",
          summary: `PACT recording disabled (${reason})`,
          outcome: "skip",
          data: { reason },
        });
        return;
      }
      if (env.NEXUS_AGENT_OUTPUT_HOOK !== undefined) throw new RecordingError("recording_hook_configuration_conflict");
      const address = server.address() as AddressInfo | null;
      if (!address || typeof address === "string") throw new RecordingError("recording_listener_unavailable");
      const host = address.address === "0.0.0.0" ? "127.0.0.1" : address.address === "::" ? "[::1]"
        : address.address.includes(":") ? `[${address.address}]` : address.address;
      const gateway = config.gatewayUrl ?? `http://${host}:${address.port}`;
      if (registry.owner) throw new RecordingError("recording_process_already_owned");
      Object.assign(registry, { owner, gateway, error: undefined });
      // Explicit new format/directory: never reopen or clear legacy source-gap targets.
      const hookConfig = deriveVerifiedRecordingConfig(config, {
        root: join(config.root, "hooks"),
        gatewayUrl: gateway,
      });
      await attemptConnect(hookConfig, gateway, env);
    } catch (error) {
      const code = error instanceof RecordingError ? error.code : "recording_hook_unavailable";
      if (!registry.owner || registry.owner === owner) Object.assign(registry, { owner, error: code });
      process.stderr.write(`[gateway:recording] ${code}\n`);
    }
  })(); };
  server.once("listening", listening);
  if (server.listening) { server.removeListener("listening", listening); listening(); }
  let stopping: Promise<void> | undefined;
  return { stop() {
    stopped = true; clearRetry(); server.removeListener("listening", listening);
    return stopping ??= (async () => {
      try {
        // Observe both promises immediately: stop may reject while startup settles.
        const results = await Promise.allSettled([pending, service?.stop()]);
        await service?.stop();
        const failed = results.find(result => result.status === "rejected");
        if (failed?.status === "rejected") throw failed.reason;
      } finally {
        clearRetry();
        if (registry.owner === owner) { delete registry.reader; delete registry.owner; delete registry.gateway; delete registry.error; }
      }
    })();
  } };
}
