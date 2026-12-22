import net from "node:net";

/** Default bounded retry budget matching Rust `mcp_hub_client` and `terminal_client`. */
export const PIPE_BUSY_RETRY_BUDGET_MS = 2_000;
export const PIPE_BUSY_RETRY_INTERVAL_MS = 20;

const RETRYABLE_PIPE_CODES = new Set(["EBUSY", "ENOENT", "EPIPE"]);

export function isWindowsNamedPipePath(endpointPath: string): boolean {
  return endpointPath.startsWith("\\\\.\\pipe\\");
}

export function isRetryableWindowsPipeError(
  endpointPath: string,
  error: NodeJS.ErrnoException | null | undefined,
): boolean {
  if (!isWindowsNamedPipePath(endpointPath)) return false;
  const code = error?.code;
  return typeof code === "string" && RETRYABLE_PIPE_CODES.has(code);
}

export interface ConnectLocalIpcOptions {
  timeoutMs?: number;
  signal?: AbortSignal;
  retryBudgetMs?: number;
  retryIntervalMs?: number;
  connectImpl?: (endpointPath: string) => net.Socket;
}

/**
 * Connect to a local Unix domain socket or Windows named pipe.
 *
 * On Unix paths, performs a single `net.createConnection({ path })` with zero retries.
 * On Windows named pipes (`\\.\pipe\...`), retries transient `ERROR_PIPE_BUSY` (`EBUSY`/`ENOENT`/`EPIPE`)
 * up to `min(retryBudgetMs, timeoutMs)` so concurrent clients never fail during the server's
 * accept-to-create window.
 */
export async function connectLocalIpcSocket(
  endpointPath: string,
  options: ConnectLocalIpcOptions = {},
): Promise<net.Socket> {
  const {
    timeoutMs,
    signal,
    retryBudgetMs = PIPE_BUSY_RETRY_BUDGET_MS,
    retryIntervalMs = PIPE_BUSY_RETRY_INTERVAL_MS,
    connectImpl = (p) => net.createConnection({ path: p }),
  } = options;

  signal?.throwIfAborted();
  const effectiveBudget =
    timeoutMs !== undefined && timeoutMs > 0
      ? Math.min(retryBudgetMs, timeoutMs)
      : retryBudgetMs;
  const deadline = Date.now() + effectiveBudget;

  while (true) {
    signal?.throwIfAborted();
    try {
      return await connectOnce(endpointPath, timeoutMs, signal, connectImpl);
    } catch (error) {
      const errno = error as NodeJS.ErrnoException;
      const remaining = deadline - Date.now();
      if (!isRetryableWindowsPipeError(endpointPath, errno) || remaining <= 0) {
        throw error;
      }
      await sleepWithSignal(Math.min(retryIntervalMs, remaining), signal);
    }
  }
}

function connectOnce(
  endpointPath: string,
  timeoutMs: number | undefined,
  signal: AbortSignal | undefined,
  connectImpl: (endpointPath: string) => net.Socket,
): Promise<net.Socket> {
  return new Promise<net.Socket>((resolve, reject) => {
    const socket = connectImpl(endpointPath);
    let settled = false;
    let timer: ReturnType<typeof setTimeout> | undefined;

    const cleanup = () => {
      if (timer !== undefined) {
        clearTimeout(timer);
        timer = undefined;
      }
      signal?.removeEventListener("abort", onAbort);
      socket.removeListener("connect", onConnect);
      socket.removeListener("error", onError);
    };

    const onAbort = () => {
      if (settled) return;
      settled = true;
      cleanup();
      socket.destroy();
      const abortErr = signal?.reason instanceof Error
        ? signal.reason
        : Object.assign(new Error("local IPC connect aborted"), { name: "AbortError" });
      reject(abortErr);
    };

    const onConnect = () => {
      if (settled) return;
      settled = true;
      cleanup();
      resolve(socket);
    };

    const onError = (error: Error) => {
      if (settled) return;
      settled = true;
      cleanup();
      socket.destroy();
      reject(error);
    };

    if (signal?.aborted) {
      onAbort();
      return;
    }
    signal?.addEventListener("abort", onAbort, { once: true });

    if (timeoutMs !== undefined && timeoutMs > 0) {
      timer = setTimeout(() => {
        if (settled) return;
        settled = true;
        cleanup();
        socket.destroy();
        reject(Object.assign(new Error(`local IPC connect timed out after ${timeoutMs}ms`), { code: "ETIMEDOUT" }));
      }, timeoutMs);
    }

    socket.once("connect", onConnect);
    socket.once("error", onError);
  });
}

function sleepWithSignal(ms: number, signal?: AbortSignal): Promise<void> {
  if (ms <= 0) return Promise.resolve();
  return new Promise<void>((resolve, reject) => {
    if (signal?.aborted) {
      reject(signal.reason instanceof Error ? signal.reason : new Error("aborted"));
      return;
    }
    const onAbort = () => {
      clearTimeout(timer);
      reject(signal?.reason instanceof Error ? signal.reason : new Error("aborted"));
    };
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    signal?.addEventListener("abort", onAbort, { once: true });
  });
}
