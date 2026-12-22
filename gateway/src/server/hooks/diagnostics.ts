import type { HookMessage } from "@shared/types";
import type { HookDiagnosticsReader } from "../api/http";
import type { SafeStatusErrorClass } from "../store/storageErrors";
import type { BlockingGateStatus } from "./blockingOutboundGate";
import type { BeforeSendOutcome } from "./eventAdapter";

export interface BeforeSendEvalOptions {
  /** Hook IDs excluded from this evaluation (e.g. voice-cleanup on synchronous prompt ingress). */
  excludeHookIds?: readonly string[];
}

export type BeforeSendEvaluator = (
  message: HookMessage,
  evaluationId: string,
  options?: BeforeSendEvalOptions,
) => Promise<BeforeSendOutcome>;

export interface GatewayHookServiceStatus {
  status: "ok" | "degraded";
  lastError: SafeStatusErrorClass | null;
  since: number | null;
  consecutiveFailures: number;
  pendingReceipts: number;
  abandonedReceipts: number;
  blockingGate?: BlockingGateStatus;
}

let activeDiagnostics: HookDiagnosticsReader | undefined;
let activeStatusReader: (() => GatewayHookServiceStatus) | undefined;
let activeBlockingGateStatusReader: (() => BlockingGateStatus) | undefined;
let activeBeforeSendEvaluator: BeforeSendEvaluator | undefined;

export function setGatewayBeforeSendEvaluator(
  evaluator: BeforeSendEvaluator | undefined,
): void {
  activeBeforeSendEvaluator = evaluator;
}

export function gatewayBeforeSendEvaluator(): BeforeSendEvaluator | undefined {
  return activeBeforeSendEvaluator;
}

export function setGatewayHookDiagnostics(
  diagnostics: HookDiagnosticsReader | undefined,
  statusReader?: () => GatewayHookServiceStatus,
): void {
  activeDiagnostics = diagnostics;
  activeStatusReader = statusReader;
}

export function setGatewayBlockingGateStatus(
  statusReader: (() => BlockingGateStatus) | undefined,
): void {
  activeBlockingGateStatusReader = statusReader;
}

export function gatewayBlockingGateStatus(): BlockingGateStatus | undefined {
  return activeBlockingGateStatusReader?.();
}

export function gatewayHookDiagnostics(): HookDiagnosticsReader | undefined {
  return activeDiagnostics;
}

/** Read-only sanitized health/resilience status for the process-local hook service. */
export function gatewayHookServiceStatus(): GatewayHookServiceStatus | undefined {
  const base = activeStatusReader?.();
  if (!base) return undefined;
  const gate = base.blockingGate ?? activeBlockingGateStatusReader?.();
  if (!gate) return base;
  return {
    ...base,
    status: base.status === "degraded" || gate.status === "degraded" ? "degraded" : "ok",
    blockingGate: gate,
  };
}
