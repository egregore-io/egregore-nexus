import type { Client } from "@libsql/client";
import { spawn } from "node:child_process";
import { createHash, randomBytes } from "node:crypto";
import type { WorkerCloseMode } from "../hooks/persistentProcessRunner";
import { join } from "node:path";
import type { Server } from "node:http";
import type { AddressInfo } from "node:net";
import { performance } from "node:perf_hooks";
import { sharedDaemonPushConnector, type DaemonPushConnection } from "../agui/daemonPushRelay.mjs";
import { AgentEventHook, agentHookRequest } from "../hooks/agentEventHook";
import { ProcessingAdapterError } from "../hooks/processingAdapter";
import { acquireRecordingRoot, recordingConfig, RecordingError, type RecordingConfig } from "./config";
import { createDirectRecordingReader, type DirectRecordingHealth } from "./directReader";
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
const defaultMonotonicNow = (): number => performance.now();

const ALLOWED_EVENT_KINDS = new Set([
  "text", "thinking", "user_input", "tool_call", "plan", "commands", "turn_end", "compaction",
]);
const SAFE_TOKEN_RE = /^[A-Za-z0-9._:-]{1,128}$/;
const DEFAULT_MAINTENANCE_MIN_COMMITS = 16;
const DEFAULT_MAINTENANCE_IDLE_MS = 5_000;
const DEFAULT_MAINTENANCE_INTERVAL_MS = 60_000;
const DEFAULT_MAINTENANCE_TIMEOUT_MS = 300_000;
const MAINTENANCE_DEFER_DELAY_MS = 250;

function jsonAsciiEscape(text: string): string {
  return JSON.stringify(text).replace(/[^\x20-\x7e]/g, ch => {
    const code = ch.charCodeAt(0);
    return `\\u${code.toString(16).padStart(4, "0")}`;
  });
}

/** Deterministic per-agent recording directory ID matching Python `hook_codec.agent_recording_identity`. */
export function agentRecordingIdentity(gateway: string, agentId: string): string {
  const canonical = `{"agentId":${jsonAsciiEscape(agentId)},"gateway":${jsonAsciiEscape(gateway)}}\n`;
  return `nexus_agent_${createHash("sha256").update(canonical, "utf8").digest("hex")}`;
}

export interface HookMaintenanceSchedulerOptions {
  gateway: string;
  releaseAgent: (agentId: string) => Promise<boolean>;
  setMaintainingAgent: (agentId: string | undefined) => void;
  runMaintenance: (recordingId: string, signal: AbortSignal) => Promise<void>;
  minCommits?: number;
  idleMs?: number;
  minIntervalMs?: number;
  checkIntervalMs?: number;
  now?: () => number;
}

interface AgentMaintenanceState {
  commits: number;
  lastCommitMs: number;
  lastRunMs?: number;
}

/** Off-path PACT maintenance scheduler: compacts one idle agent at a time outside the write path. */
export class HookMaintenanceScheduler {
  private readonly states = new Map<string, AgentMaintenanceState>();
  private readonly minCommits: number;
  private readonly idleMs: number;
  private readonly minIntervalMs: number;
  private readonly now: () => number;
  private timer?: ReturnType<typeof setInterval>;
  private active?: Promise<void>;
  private activeAbort?: AbortController;
  private stopped = false;

  constructor(private readonly options: HookMaintenanceSchedulerOptions) {
    this.minCommits = Math.max(1, options.minCommits ?? DEFAULT_MAINTENANCE_MIN_COMMITS);
    this.idleMs = Math.max(0, options.idleMs ?? DEFAULT_MAINTENANCE_IDLE_MS);
    this.minIntervalMs = Math.max(0, options.minIntervalMs ?? DEFAULT_MAINTENANCE_INTERVAL_MS);
    this.now = options.now ?? defaultMonotonicNow;
    const checkMs = Math.max(10, options.checkIntervalMs ?? Math.max(1_000, this.idleMs));
    this.timer = setInterval(() => {
      void this.tick().catch(() => undefined);
    }, checkMs);
    this.timer.unref?.();
  }

  noteCommit(agentId: string): void {
    if (this.stopped || !agentId || agentId === "unknown") return;
    const now = this.now();
    const existing = this.states.get(agentId);
    if (existing) {
      existing.commits += 1;
      existing.lastCommitMs = now;
    } else {
      if (this.states.size >= 512) {
        const oldest = this.states.keys().next().value;
        if (oldest !== undefined) this.states.delete(oldest);
      }
      this.states.set(agentId, { commits: 1, lastCommitMs: now });
    }
  }

  async tick(): Promise<boolean> {
    if (this.stopped || this.active) return false;
    const now = this.now();
    let candidate: { agentId: string; state: AgentMaintenanceState } | undefined;
    for (const [agentId, state] of this.states) {
      if (state.commits < this.minCommits) continue;
      if (now - state.lastCommitMs < this.idleMs) continue;
      if (state.lastRunMs !== undefined && now - state.lastRunMs < this.minIntervalMs) continue;
      if (!candidate || state.lastCommitMs < candidate.state.lastCommitMs) {
        candidate = { agentId, state };
      }
    }
    if (!candidate) return false;
    const { agentId, state } = candidate;
    const recordingId = agentRecordingIdentity(this.options.gateway, agentId);
    const controller = new AbortController();
    this.activeAbort = controller;
    let ran = false;
    this.active = (async () => {
      this.options.setMaintainingAgent(agentId);
      try {
        if (this.stopped || controller.signal.aborted) return;
        await this.options.releaseAgent(agentId);
        if (this.stopped || controller.signal.aborted) return;
        await this.options.runMaintenance(recordingId, controller.signal);
        state.commits = 0;
        ran = true;
      } catch {
        // Bounded retry on next minIntervalMs window; never disrupt live recording.
      } finally {
        state.lastRunMs = this.now();
        this.options.setMaintainingAgent(undefined);
        this.activeAbort = undefined;
        this.active = undefined;
      }
    })();
    await this.active;
    return ran;
  }

  async stop(): Promise<void> {
    this.stopped = true;
    if (this.timer) {
      clearInterval(this.timer);
      this.timer = undefined;
    }
    this.activeAbort?.abort();
    await this.active?.catch(() => undefined);
  }
}

function spawnOffPathMaintenance(
  python: string,
  root: string,
  recordingId: string,
  timeoutMs: number,
  signal: AbortSignal,
): Promise<void> {
  if (signal.aborted) return Promise.resolve();
  return new Promise((resolve, reject) => {
    const env: NodeJS.ProcessEnv = { ...process.env, PYTHONUNBUFFERED: "1" };
    delete env.PYTHONPATH;
    delete env.PYTHONHOME;
    const child = spawn(
      python,
      ["-I", "-m", "nexus_pact_recorder.hook_maintenance", "--root", root, "--recording-id", recordingId],
      { env, shell: false, stdio: ["ignore", "ignore", "ignore"], cwd: root },
    );
    let settled = false;
    const finish = (err?: Error) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      signal.removeEventListener("abort", onAbort);
      if (err) reject(err);
      else resolve();
    };
    const killChild = () => {
      try { child.kill("SIGKILL"); } catch { /* ignore */ }
    };
    const onAbort = () => {
      killChild();
      finish();
    };
    const timer = setTimeout(() => {
      killChild();
      finish(new Error("recording_maintenance_timeout"));
    }, timeoutMs);
    timer.unref?.();
    signal.addEventListener("abort", onAbort, { once: true });
    child.once("error", err => finish(err));
    child.once("close", code => {
      if (code === 0 || signal.aborted) finish();
      else finish(new Error(`recording_maintenance_exit_${code ?? "signal"}`));
    });
  });
}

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
  /** Optional lane selector when sharing one HotCacheStore with non-PACT consumers. */
  laneFilter?: (laneKey: string) => boolean;
  /** Override durable consumer mode (defaults to true for on-disk HotCacheStore). */
  durableMode?: boolean;
  /** Minimum per-lane retry cooldown in ms after durable write failure. Default: 25. */
  minRetryDelayMs?: number;
  /** Optional commit notification for off-path per-agent maintenance scheduling. */
  onCommit?: (agentId: string) => void;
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
  private readonly rawNow: () => number;
  private lastRawNow: number | undefined;
  private monotonicElapsed = 0;
  private readonly lanes = new Map<string, RecordingLane>();
  private readonly laneBackoff = new Map<string, LaneBackoff>();
  private readonly reportedErrors = new WeakSet<object>();
  private readonly recordBatch?: (events: unknown[], checkpoint?: string) => Promise<void>;
  private readonly onCommit?: (agentId: string) => void;
  private maintainingAgentId?: string;
  private readonly cache: HotCacheLaneDispatcher<RecordingAdmission>;

  constructor(
    readonly gateway: string,
    private readonly record: (event: unknown) => Promise<void>,
    options: HookRecordingOptions = {},
  ) {
    this.outageThreshold = options.outageThreshold ?? DEFAULT_OUTAGE_THRESHOLD;
    this.cooldownMs = options.cooldownMs ?? DEFAULT_COOLDOWN_MS;
    this.maxCooldownMs = options.maxCooldownMs ?? Math.max(this.cooldownMs, DEFAULT_MAX_COOLDOWN_MS);
    this.rawNow = options.now ?? defaultMonotonicNow;
    this.recordBatch = options.recordBatch;
    this.onCommit = options.onCommit;
    if (!Number.isSafeInteger(this.outageThreshold) || this.outageThreshold < 1 || this.outageThreshold > 100
      || !Number.isSafeInteger(this.cooldownMs) || this.cooldownMs < 1 || this.cooldownMs > 300_000
      || !Number.isSafeInteger(this.maxCooldownMs) || this.maxCooldownMs < this.cooldownMs || this.maxCooldownMs > 300_000) {
      throw new RecordingError("recording_hotcache_configuration_invalid");
    }
    this.cache = new HotCacheLaneDispatcher(
      (raw, admission) => this.commit(raw, admission),
      options,
      {
        laneKey: admission => admission.key,
        eventKind: admission => admission.meta.eventKind,
        invocationId: admission => admission.meta.invocationId,
        nextAttemptDelayMs: admission => this.entryDelayMs(admission.key, admission.meta.agentId),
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

  setMaintainingAgent(agentId: string | undefined): void {
    this.maintainingAgentId = agentId;
  }

  private entryDelayMs(key: string, agentId?: string): number {
    const now = this.monotonicNow();
    const sharedDelay = remainingCooldownMs(this.outage, now, this.maxCooldownMs);
    const laneDelay = remainingCooldownMs(this.laneBackoff.get(key)?.window, now, this.maxCooldownMs);
    const maintDelay = agentId && this.maintainingAgentId === agentId ? MAINTENANCE_DEFER_DELAY_MS : 0;
    return Math.max(sharedDelay, laneDelay, maintDelay);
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
        lane: { state: "waiting", error: null, invocation: request.invocationId },
      };
      this.admitted(admission);
      return admission;
    } catch {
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

  private async commitBatch(raws: unknown[], admissions: RecordingAdmission[], checkpoint?: string): Promise<void> {
    const last = admissions[admissions.length - 1]!;
    const effectiveCheckpoint = checkpoint ?? JSON.stringify({ hotcache_epoch: this.serviceEpoch, seq: last.seq });
    return this.commitWith(() => this.recordBatch!(raws, effectiveCheckpoint), last);
  }

  private async commit(raw: unknown, admission: RecordingAdmission): Promise<void> {
    return this.commitWith(() => this.record(raw), admission);
  }

  private async commitWith(
    write: () => Promise<void>,
    { key, epoch, fault, meta, lane }: RecordingAdmission,
  ): Promise<void> {
    try {
      await write();
      // Any verified commit proves the shared writer is alive; clear shared outage and this lane's backoff.
      this.consecutiveSharedFailures = 0;
      this.outage = undefined;
      this.laneBackoff.delete(key);
      if (!this.stopped && epoch === this.epoch && this.lanes.get(key) === lane) {
        lane.state = "active";
        lane.error = null;
        if (this.fault === fault) this.fault = undefined;
      }
      if (meta.agentId !== "unknown") {
        this.onCommit?.(meta.agentId);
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
  }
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
    maintenanceEnabled?: boolean;
    maintenanceMinCommits?: number;
    maintenanceIdleMs?: number;
    maintenanceIntervalMs?: number;
    maintenanceTimeoutMs?: number;
    maintenanceRunner?: (recordingId: string, signal: AbortSignal) => Promise<void>;
  } = {},
): Promise<RecordingReader & { hotCache: HotCacheStore; stop(): Promise<void> }> {
  if (!connection.registerAgentHook) throw new RecordingError("recording_hook_transport_unavailable");
  const owner = await acquireRecordingRoot(config.root, gateway, config.python);
  const ownsHotCache = !options.hotCacheStore;
  let hotCache: HotCacheStore | undefined = options.hotCacheStore;
  let process: AgentEventHook | undefined;
  let health: HookRecordingHealth | undefined;
  let maintenance: HookMaintenanceScheduler | undefined;
  let detach: (() => void) | undefined;
  let reader: Awaited<ReturnType<typeof createDirectRecordingReader>> | undefined;
  let stopping: Promise<void> | undefined;
  const stop = () => stopping ??= (async () => {
    health?.stop(); detach?.(); detach = undefined;
    // Stop off-path maintenance before draining/releasing root ownership.
    await maintenance?.stop();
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
    process = new AgentEventHook({ command: [config.python, "-I", "-m", "nexus_pact_recorder.hook_runner",
      "--root", config.root, "--gateway", gateway, "--generation", generation], generation });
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
        onCommit: agentId => maintenance?.noteCommit(agentId),
      },
    );
    if (options.maintenanceEnabled !== false) {
      const maintTimeoutMs = options.maintenanceTimeoutMs ?? DEFAULT_MAINTENANCE_TIMEOUT_MS;
      maintenance = new HookMaintenanceScheduler({
        gateway,
        releaseAgent: agentId => process!.releaseAgent(agentId),
        setMaintainingAgent: agentId => health?.setMaintainingAgent(agentId),
        runMaintenance: options.maintenanceRunner
          ?? ((recordingId, signal) => {
            owner.assertHeld();
            return spawnOffPathMaintenance(config.python, config.root, recordingId, maintTimeoutMs, signal);
          }),
        ...(options.maintenanceMinCommits !== undefined ? { minCommits: options.maintenanceMinCommits } : {}),
        ...(options.maintenanceIdleMs !== undefined ? { idleMs: options.maintenanceIdleMs } : {}),
        ...(options.maintenanceIntervalMs !== undefined ? { minIntervalMs: options.maintenanceIntervalMs } : {}),
      });
    }
    reader = await createDirectRecordingReader({ ...config, gatewayUrl: gateway },
      { identity: "nexus-agent-hook", generation }, binding => health!.status(binding), { mode: "hook", maxReaders: 4 });
    health.resumePending();
    detach = connection.registerAgentHook(event => health!.enqueue(event), error => health!.report(error), () => health!.ready());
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
  } = {}): { stop(): Promise<void> } {
  let stopped = false; let pending: Promise<void> = Promise.resolve();
  let service: Awaited<ReturnType<typeof createHookRecordingService>> | undefined;
  let retryTimer: ReturnType<typeof setTimeout> | undefined;
  let retryAttempt = 0;
  const owner = {}; const registry = recordingRegistry();
  const clearRetry = () => {
    if (retryTimer) { clearTimeout(retryTimer); retryTimer = undefined; }
  };
  const attemptConnect = async (
    hookConfig: NonNullable<Awaited<ReturnType<typeof recordingConfig>>>,
    gateway: string,
    env: NodeJS.ProcessEnv,
  ): Promise<void> => {
    if (stopped || (registry.owner && registry.owner !== owner)) return;
    try {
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
      const created = await createHookRecordingService(hookConfig, gateway, connection, {
        ...(sharedHotCache ? { hotCacheStore: sharedHotCache } : {}),
        cursorStore,
      });
      if (stopped || (registry.owner && registry.owner !== owner)) {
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
      const config = await recordingConfig(env);
      if (!config || stopped) return;
      if (env.NEXUS_AGENT_OUTPUT_HOOK !== undefined) throw new RecordingError("recording_hook_configuration_conflict");
      const address = server.address() as AddressInfo | null;
      if (!address || typeof address === "string") throw new RecordingError("recording_listener_unavailable");
      const host = address.address === "0.0.0.0" ? "127.0.0.1" : address.address === "::" ? "[::1]"
        : address.address.includes(":") ? `[${address.address}]` : address.address;
      const gateway = config.gatewayUrl ?? `http://${host}:${address.port}`;
      if (registry.owner) throw new RecordingError("recording_process_already_owned");
      Object.assign(registry, { owner, gateway, error: undefined });
      // Explicit new format/directory: never reopen or clear legacy source-gap targets.
      const hookConfig = await recordingConfig({ NEXUS_RECORDING_PYTHON: config.python,
        NEXUS_RECORDING_ROOT: join(config.root, "hooks"), NEXUS_RECORDING_GATEWAY_URL: gateway });
      if (!hookConfig) throw new RecordingError("recording_hook_transport_unavailable");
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
