import type { PreparedProcessing, ProcessingFinishRequest, ProcessingRequest } from "@shared/types";
import type { PersistentProcessRunnerOptions } from "./persistentProcessRunner";
import { ProcessingAdapterError } from "./processingAdapter";

export interface ProcessingDestination { identity: string; generation: string }
export interface ProcessingDefinition {
  generation: string;
  events: readonly ("agent.input" | "agent.output")[];
  /** Omit only for an explicitly configured recording-only identity preparation. */
  transform?: PersistentProcessRunnerOptions;
  optional?: ProcessingDestination;
}
export interface ProcessingHandoff {
  protocol: "nexus.processing.handoff/v1";
  handoffId: string;
  invocationId: string;
  generation: string;
  event: ProcessingRequest["event"];
  binding: ProcessingRequest["binding"];
  preparedDigest: string;
  prepared: PreparedProcessing;
  core: ProcessingFinishRequest["core"];
  destination: ProcessingDestination;
}
export type ProcessingHandoffOutcome = { kind: "not_configured" }
  | { kind: "accepted"; handoffId: string }
  | { kind: "not_admitted"; reason: "capacity" | "configuration_unavailable" };
export interface ProcessingOptionalExecutor {
  destination: ProcessingDestination;
  /** Direct invocation. Completion is generic, not independent native receipt verification. */
  execute(payload: ProcessingHandoff, options: { signal: AbortSignal }): Promise<void>;
  /** Must actually join owned children/operations; resolving early violates this contract. */
  close(): Promise<void>;
}
export type ProcessingErrorCode = ConstructorParameters<typeof ProcessingAdapterError>[0];
/** Explicit owner promise: after retirement this work ID must never be retried or reused. */
export type ProcessingRelease = { invocationId: string; generation: string } & (
  { preparedDigest: string; workDigest?: never } | { workDigest: string; preparedDigest?: never }
);
export interface ProcessingRetry { attempts: number; nextRetry: number; error?: ProcessingErrorCode }
export interface ProcessingJob extends ProcessingRetry {
  request: ProcessingRequest; workDigest: string; prepared?: PreparedProcessing; finish?: ProcessingFinishRequest; finishDigest?: string;
  outcome?: ProcessingHandoffOutcome; terminal?: true; destination?: ProcessingDestination;
}
export interface StoredProcessingJob extends ProcessingJob { sequence: number; lane: string }
export interface ProcessingSideWork extends ProcessingRetry {
  payload: ProcessingHandoff; state: "pending" | "completed" | "terminal";
}
export interface StoredProcessingSideWork extends ProcessingSideWork { sequence: number; lane: string }
export interface ProcessingLimits {
  mainItems: number; mainBytes: number; laneItems: number; laneBytes: number;
  optionalItems: number; optionalBytes: number; optionalLaneItems: number; optionalLaneBytes: number;
  workerSlots: number; retryBaseMs: number; retryMaxMs: number;
}
export const DEFAULT_PROCESSING_LIMITS: Readonly<ProcessingLimits> = Object.freeze({
  mainItems: 4096, mainBytes: 64 * 1024 * 1024, laneItems: 256, laneBytes: 8 * 1024 * 1024,
  optionalItems: 4096, optionalBytes: 64 * 1024 * 1024, optionalLaneItems: 256, optionalLaneBytes: 8 * 1024 * 1024,
  workerSlots: 8, retryBaseMs: 100, retryMaxMs: 30_000,
});
export function processingLimits(raw: Partial<ProcessingLimits> = {}): ProcessingLimits {
  if (Object.keys(raw).some(key => !Object.hasOwn(DEFAULT_PROCESSING_LIMITS, key))) throw new ProcessingAdapterError("invalid_request");
  const value = { ...DEFAULT_PROCESSING_LIMITS, ...raw };
  for (const key of Object.keys(value) as (keyof ProcessingLimits)[]) {
    if (!Number.isSafeInteger(value[key]) || value[key] < 1 || value[key] > DEFAULT_PROCESSING_LIMITS[key]) throw new ProcessingAdapterError("invalid_request");
  }
  if (value.retryBaseMs > value.retryMaxMs) throw new ProcessingAdapterError("invalid_request");
  return value;
}
/** Fixed-size metadata, bounded delay, and no cumulative retry cutoff. */
export function nextProcessingRetry(attempts: number, now: number, limits: ProcessingLimits): number {
  return now + Math.min(limits.retryMaxMs, limits.retryBaseMs * 2 ** Math.min(attempts, 20));
}
