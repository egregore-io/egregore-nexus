import type { HookDiagnosticsReader } from "../api/http";
import type { SafeStatusErrorClass } from "../store/storageErrors";
import type { BlockingGateStatus } from "./blockingOutboundGate";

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
