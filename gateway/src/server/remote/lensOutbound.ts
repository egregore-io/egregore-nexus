import WebSocket, { type RawData } from "ws";

// RFC 7692 permessage-deflate for browser-facing /lens/socket connections.
// ws only negotiates compression when the browser offers permessage-deflate.
// No-context-takeover + bounded window/memLevel + concurrencyLimit keep zlib
// memory strictly bounded (~200 KiB peak across the process, 0 B idle), while
// threshold leaves tiny interactive and control frames uncompressed.
export const LENS_PER_MESSAGE_DEFLATE = {
  threshold: 1024,
  concurrencyLimit: 4,
  clientNoContextTakeover: true,
  serverNoContextTakeover: true,
  serverMaxWindowBits: 14,
  clientMaxWindowBits: 14,
  zlibDeflateOptions: {
    level: 5,
    memLevel: 6,
    chunkSize: 8 * 1024,
  },
  zlibInflateOptions: {
    chunkSize: 8 * 1024,
  },
} as const;

export const LENS_SMALL_FRAME_MAX_BYTES = 4 * 1024;
export const LENS_BULK_LOW_WATER_BYTES = 64 * 1024;
const LENS_PACE_PING_THRESHOLD_BYTES = 32 * 1024;
const BULK_RETRY_POLL_MS = 25;
const PACE_PROBE = Buffer.from("pace");

interface QueuedFrame {
  data: RawData;
  binary: boolean;
  size: number;
}

interface DrainableSocket {
  once?(event: "drain", listener: () => void): void;
  off?(event: "drain", listener: () => void): void;
  removeListener?(event: "drain", listener: () => void): void;
}

function frameSize(data: RawData): number {
  if (typeof data === "string") return Buffer.byteLength(data);
  if (Array.isArray(data)) return data.reduce((n, item) => n + item.byteLength, 0);
  return data.byteLength;
}

export interface LensOutboundQueue {
  enqueue(data: RawData, binary: boolean): boolean;
  clear(): void;
}

/**
 * Pace /lens/socket outbound frames in ONE strict FIFO queue so only WebSocket
 * control frames (ping/pong) may interleave ahead of queued data frames. Large
 * frames wait for drain and a pace probe pong before the next queued frame is
 * sent so megabytes of backlog never starve heartbeats, while preserving exact
 * send order across big and small frames alike.
 */
export function createLensOutboundQueue(
  socket: WebSocket,
  options: { maxBytes: number; onOverflow: () => void },
): LensOutboundQueue {
  const queue: QueuedFrame[] = [];
  let queuedBytes = 0;
  let inFlight = false;
  let awaitingPacePong = false;
  let pumping = false;
  let closed = false;
  let retryTimer: ReturnType<typeof setTimeout> | undefined;
  let drainAttached = false;

  const rawSocket = () => (socket as unknown as { _socket?: DrainableSocket })._socket;

  const onPong = (data: Buffer) => {
    if (!awaitingPacePong || !Buffer.isBuffer(data) || !data.equals(PACE_PROBE)) return;
    awaitingPacePong = false;
    inFlight = false;
    if (!closed) pump();
  };
  socket.on("pong", onPong);

  const clearWaiters = () => {
    if (retryTimer !== undefined) {
      clearTimeout(retryTimer);
      retryTimer = undefined;
    }
    if (drainAttached) {
      drainAttached = false;
      const raw = rawSocket();
      if (raw?.off) raw.off("drain", onDrain);
      else raw?.removeListener?.("drain", onDrain);
    }
  };

  const onDrain = () => {
    drainAttached = false;
    if (retryTimer !== undefined) {
      clearTimeout(retryTimer);
      retryTimer = undefined;
    }
    pump();
  };

  const scheduleWake = () => {
    if (closed) return;
    if (!drainAttached) {
      const raw = rawSocket();
      if (raw?.once) {
        drainAttached = true;
        raw.once("drain", onDrain);
      }
    }
    if (retryTimer === undefined) {
      retryTimer = setTimeout(() => {
        retryTimer = undefined;
        pump();
      }, BULK_RETRY_POLL_MS);
      retryTimer.unref?.();
    }
  };

  const pump = () => {
    if (closed || inFlight || pumping || socket.readyState !== WebSocket.OPEN) return;
    pumping = true;
    try {
      clearWaiters();

      while (queue.length > 0 && !inFlight && socket.readyState === WebSocket.OPEN) {
        if (socket.bufferedAmount >= LENS_BULK_LOW_WATER_BYTES) {
          scheduleWake();
          return;
        }

        const next = queue.shift()!;
        queuedBytes = Math.max(0, queuedBytes - next.size);

        if (next.size <= LENS_SMALL_FRAME_MAX_BYTES) {
          socket.send(next.data, { binary: next.binary }, () => {});
          continue;
        }

        inFlight = true;
        const paceAfter =
          (queue.length > 0 || next.size >= LENS_PACE_PING_THRESHOLD_BYTES) &&
          typeof socket.ping === "function";
        socket.send(next.data, { binary: next.binary }, () => {
          if (closed || socket.readyState !== WebSocket.OPEN) {
            inFlight = false;
            return;
          }
          if (paceAfter || queue.length > 0) {
            if (typeof socket.ping === "function") {
              awaitingPacePong = true;
              socket.ping(PACE_PROBE);
              return;
            }
          }
          inFlight = false;
          if (!pumping) pump();
        });
      }
    } finally {
      pumping = false;
    }
  };

  const clear = () => {
    if (closed) return;
    closed = true;
    queue.length = 0;
    queuedBytes = 0;
    inFlight = false;
    awaitingPacePong = false;
    socket.off("pong", onPong);
    clearWaiters();
  };

  socket.once("close", clear);

  return {
    enqueue(data: RawData, binary: boolean): boolean {
      if (closed || socket.readyState !== WebSocket.OPEN) return false;
      const size = frameSize(data);
      if (socket.bufferedAmount + queuedBytes + size > options.maxBytes) {
        clear();
        options.onOverflow();
        return false;
      }
      queuedBytes += size;
      queue.push({ data, binary, size });
      pump();
      return true;
    },
    clear,
  };
}
