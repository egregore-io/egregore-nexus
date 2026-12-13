export interface PlainNodeDaemonQueryOptions {
  nexusHome?: string;
  requestId?: string;
  timeoutMs?: number;
  /** T-1234: required. Every daemon call names its principal; there is no default caller. */
  caller: import("./ipc").DaemonIpcCaller;
}

/** The Gateway's own service principal (mirror of ipc.ts GATEWAY_SERVICE_IPC_CALLER). */
export const GATEWAY_SERVICE_IPC_CALLER: import("./ipc").DaemonIpcCaller;

export function callDaemonQuery<T = unknown>(
  method: string,
  params: unknown,
  options: PlainNodeDaemonQueryOptions,
): Promise<T>;
