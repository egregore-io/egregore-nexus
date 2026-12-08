export interface PlainNodeDaemonQueryOptions {
  nexusHome?: string;
  requestId?: string;
  timeoutMs?: number;
  caller?: import("./ipc").DaemonIpcCaller;
}

export function callDaemonQuery<T = unknown>(
  method: string,
  params: unknown,
  options?: PlainNodeDaemonQueryOptions,
): Promise<T>;
