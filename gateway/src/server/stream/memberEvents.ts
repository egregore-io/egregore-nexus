import { gatewayChangeBus, type GatewayChangeBus } from "@server/store/changeBus";

const DEFAULT_HEARTBEAT_MS = 20_000;
const DEFAULT_DEBOUNCE_MS = 25;
const MEMBER_EVENT_KEYS = [
  "fleet-roster",
  "runtimes",
  "peer-links",
  "permissions",
  "notifications",
  "agent-metadata",
  "account-roster",
] as const;

export interface MemberEventsDeps {
  changeBus?: GatewayChangeBus;
  /** Keepalive comment cadence in ms. Test seam; production uses the 20s default. */
  heartbeatIntervalMs?: number;
  /** Coalesce window for bursty changeBus publications in ms. */
  debounceMs?: number;
  /** Timestamp clock; defaults to Date.now. */
  now?: () => number;
}

/**
 * Stream live member-roster, runtime-presence, and peer-link invalidation events
 * over Server-Sent Events (`GET /api/v1/members/events`).
 */
export function handleMemberEvents(
  request: Request,
  deps: MemberEventsDeps = {},
): Response {
  const changeBus = deps.changeBus ?? gatewayChangeBus;
  const heartbeatIntervalMs = Math.max(1, deps.heartbeatIntervalMs ?? DEFAULT_HEARTBEAT_MS);
  const debounceMs = Math.max(0, deps.debounceMs ?? DEFAULT_DEBOUNCE_MS);
  const now = deps.now ?? Date.now;
  const encoder = new TextEncoder();

  let closed = false;
  let debounceTimer: ReturnType<typeof setTimeout> | undefined;
  let heartbeatTimer: ReturnType<typeof setInterval> | undefined;
  let onAbort: (() => void) | undefined;
  const pendingKeys = new Set<string>();
  const unsubscribes: Array<() => void> = [];

  const stop = () => {
    if (closed) return;
    closed = true;
    if (debounceTimer !== undefined) {
      clearTimeout(debounceTimer);
      debounceTimer = undefined;
    }
    if (heartbeatTimer !== undefined) {
      clearInterval(heartbeatTimer);
      heartbeatTimer = undefined;
    }
    pendingKeys.clear();
    if (onAbort) {
      request.signal?.removeEventListener("abort", onAbort);
      onAbort = undefined;
    }
    for (const unsubscribe of unsubscribes.splice(0)) {
      unsubscribe();
    }
  };

  const body = new ReadableStream<Uint8Array>({
    start(controller) {
      if (request.signal?.aborted) {
        closed = true;
        try {
          controller.close();
        } catch {
          // Stream may already be closed.
        }
        return;
      }

      const sendRaw = (chunk: string) => {
        if (closed) return;
        try {
          controller.enqueue(encoder.encode(chunk));
        } catch {
          stop();
        }
      };

      const send = (payload: unknown) => {
        sendRaw(`data: ${JSON.stringify(payload)}\n\n`);
      };

      const flushChanged = () => {
        debounceTimer = undefined;
        if (closed || pendingKeys.size === 0) return;
        const keys = [...pendingKeys];
        pendingKeys.clear();
        send({ type: "roster.changed", keys, ts: now() });
      };

      for (const key of MEMBER_EVENT_KEYS) {
        unsubscribes.push(
          changeBus.subscribe(key, () => {
            if (closed) return;
            pendingKeys.add(key);
            if (debounceTimer === undefined) {
              debounceTimer = setTimeout(flushChanged, debounceMs);
            }
          }),
        );
      }

      heartbeatTimer = setInterval(() => {
        sendRaw(": keepalive\n\n");
      }, heartbeatIntervalMs);

      onAbort = () => {
        if (closed) return;
        stop();
        try {
          controller.close();
        } catch {
          // Stream may already be closed/errored.
        }
      };
      request.signal?.addEventListener("abort", onAbort, { once: true });

      send({ type: "roster.ready", ts: now() });
    },
    cancel() {
      stop();
    },
  });

  return new Response(body, {
    status: 200,
    headers: {
      "content-type": "text/event-stream; charset=utf-8",
      "cache-control": "no-cache, no-transform",
      connection: "keep-alive",
      "x-accel-buffering": "no",
    },
  });
}
