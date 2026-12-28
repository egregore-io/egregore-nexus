import WebSocket from "ws";

const probe = Buffer.from("lens");

interface RawWritableTransport {
  bytesWritten?: number;
  writableLength?: number;
  on?(event: "drain", listener: () => void): void;
  off?(event: "drain", listener: () => void): void;
  removeListener?(event: "drain", listener: () => void): void;
}

export interface LensHeartbeatOptions {
  intervalMs?: number;
  maxUnanswered?: number;
}

// Control frames stay on this hop. Browsers answer them natively even when
// JavaScript timers are throttled. Any incoming frame from the peer or active
// outbound drain under backpressure proves the link is alive without ever
// counting as owner activity.
export function startLensHeartbeat(
  socket: WebSocket,
  onTimeout?: () => void,
  options?: LensHeartbeatOptions,
) {
  const intervalMs = Math.max(100, options?.intervalMs ?? 20_000);
  const maxUnanswered = Math.max(1, options?.maxUnanswered ?? 2);

  const rawSocket = () =>
    (socket as unknown as { _socket?: RawWritableTransport })._socket;

  const readFlushedBytes = (): number | undefined => {
    const raw = rawSocket();
    if (typeof raw?.bytesWritten !== "number") return undefined;
    const queued = typeof raw.writableLength === "number" ? raw.writableLength : 0;
    return Math.max(0, raw.bytesWritten - queued);
  };

  const readQueuedBytes = (): number => {
    if (typeof socket.bufferedAmount === "number") return socket.bufferedAmount;
    const raw = rawSocket();
    return typeof raw?.writableLength === "number" ? raw.writableLength : 0;
  };

  let unanswered = 0;
  let drainedSinceTick = false;
  let lastFlushed = readFlushedBytes();
  let hadBackpressure = readQueuedBytes() > 0;

  const onInboundFrame = () => {
    unanswered = 0;
  };

  const onDrain = () => {
    drainedSinceTick = true;
  };

  const raw = rawSocket();
  raw?.on?.("drain", onDrain);

  const timer = setInterval(() => {
    if (socket.readyState !== WebSocket.OPEN) return;
    const flushed = readFlushedBytes();
    const queued = readQueuedBytes();
    const flushedDelta =
      flushed !== undefined && lastFlushed !== undefined ? flushed - lastFlushed : 0;
    // Count outbound flow only when queued bytes are actively draining under
    // backpressure (never when tiny control frames sit in an un-ACKed empty
    // kernel buffer on a dead peer).
    const outboundFlowing =
      drainedSinceTick || ((hadBackpressure || queued > 0) && flushedDelta > 0);
    drainedSinceTick = false;
    lastFlushed = flushed;
    hadBackpressure = queued > 0;

    if (outboundFlowing) {
      unanswered = 0;
      socket.ping(probe);
      return;
    }
    if (unanswered >= maxUnanswered) {
      onTimeout?.();
      socket.terminate();
      return;
    }
    unanswered++;
    socket.ping(probe);
  }, intervalMs);
  timer.unref();

  socket.on("pong", onInboundFrame);
  socket.on("ping", onInboundFrame);
  socket.on("message", onInboundFrame);
  socket.once("close", () => {
    clearInterval(timer);
    socket.off("pong", onInboundFrame);
    socket.off("ping", onInboundFrame);
    socket.off("message", onInboundFrame);
    if (raw?.off) raw.off("drain", onDrain);
    else raw?.removeListener?.("drain", onDrain);
  });
}
