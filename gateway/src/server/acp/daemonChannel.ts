import net from "node:net";
import { connectLocalIpcSocket } from "../daemon/pipeConnect";
import { TextDecoder } from "node:util";
import type { DaemonIpcRequest } from "../daemon/ipc";
import { parseAcpWire } from "./wire";

const FRAME_BYTES = 16 * 1024 * 1024;
const QUEUE_BYTES = 32 * 1024 * 1024;
const QUEUE_FRAMES = 16;
const ACK_BYTES = 64 * 1024;
const DEFAULT_BACKPRESSURE_TIMEOUT_MS = 30_000;
const MAX_BACKPRESSURE_TIMEOUT_MS = 300_000;
const decoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });
/**
 * The ONLY names of the private context-descriptor seam with Core (rename here).
 * Open request: `acceptsContextDescriptor: true`, sent only when requested. ACK result:
 * `descriptorSeam: 1` plus the captured native-connection incarnation `nativeConnection` and
 * the backend id `backendId` that Core certifies for this channel's descriptors.
 */
export const ACP_SEAM_OPEN_FIELD = "acceptsContextDescriptor";
export const ACP_SEAM_ACK_FIELD = "descriptorSeam";
export const ACP_SEAM_ACK_VERSION = 1;
export const ACP_SEAM_ACK_CONNECTION_FIELD = "nativeConnection";
export const ACP_SEAM_ACK_BACKEND_FIELD = "backendId";
/** An old Core's strict OpenRequest decoder refuses the unknown open field with this code. */
const OPEN_FIELD_REFUSED = -32602;
const seamText = (value: unknown): value is string => typeof value === "string" && !!value && value.length <= 256 &&
  value.trim() === value && !/[\p{Cc}\p{Cf}\p{Cs}]/u.test(value);

export interface AcpChannelSelector { agentId: string; runtimeId: string; sessionId: string; conversationId?: string }
export interface AcpChannelProfile {
  readonly target: Readonly<AcpChannelSelector>;
  readonly sendMethods: readonly string[];
  readonly limitations: readonly string[];
  readonly backend: "native-acp" | "structured-bridge";
  /** Present only when the seam was requested and Core confirmed it; cached evidence, never currency. */
  readonly descriptorSeam?: Readonly<{ nativeConnection: string; backendId: string }>;
}
export interface DaemonAcpChannel {
  readonly profile: AcpChannelProfile;
  send(raw: string): Promise<void>;
  /** Advance one frame; previous delivery stays charged until this call or close. */
  receive(): Promise<string | null>;
  /** Revoke this socket, settle owned waits and join close; never cancel the native prompt. */
  close(): Promise<void>;
}
export class AcpChannelError extends Error {
  constructor(
    readonly code: "unavailable" | "invalid_ack" | "protocol" | "capacity" | "closed" | "aborted" | "timeout" | "context_aliases_unsupported",
    readonly rpcErrorCode?: number,
  ) {
    super(code === "context_aliases_unsupported" ? "ACP context aliases unsupported by this Core" : `ACP channel ${code}`); this.name = "AcpChannelError";
  }
}
type Write = { bytes: Buffer; resolve(): void; reject(error: Error): void };

/** Internal IPC transport. Caller authority is carried only in the authenticated opening request. */
export async function connectAcpChannel(
  endpoint: string, request: DaemonIpcRequest, selector: AcpChannelSelector,
  timeoutMs: number, signal?: AbortSignal,
  backpressureTimeoutMs = DEFAULT_BACKPRESSURE_TIMEOUT_MS,
): Promise<DaemonAcpChannel> {
  signal?.throwIfAborted();
  if (!Number.isSafeInteger(timeoutMs) || timeoutMs <= 0 || timeoutMs > 60_000) throw new AcpChannelError("invalid_ack");
  if (!Number.isSafeInteger(backpressureTimeoutMs) || backpressureTimeoutMs <= 0 || backpressureTimeoutMs > MAX_BACKPRESSURE_TIMEOUT_MS) throw new AcpChannelError("invalid_ack");
  // What was sent decides what the ACK must prove; there is no reopen without the field.
  const seam = request.call.mode === "query" && (request.call.params as Record<string, unknown> | null)?.[ACP_SEAM_OPEN_FIELD] === true;
  let socket: net.Socket;
  try {
    socket = await connectLocalIpcSocket(endpoint, { timeoutMs, signal });
  } catch (error) {
    if (signal?.aborted) throw new AcpChannelError("aborted");
    if ((error as NodeJS.ErrnoException)?.code === "ETIMEDOUT") throw new AcpChannelError("timeout");
    throw new AcpChannelError("unavailable");
  }
  let closed = false; let failure: AcpChannelError | undefined;
  let opened = false; let profile!: AcpChannelProfile;
  let openResolve!: () => void; let openReject!: (error: Error) => void;
  const ready = new Promise<void>((resolve, reject) => { openResolve = resolve; openReject = reject; });
  let closeResolve!: () => void;
  const joined = new Promise<void>(resolve => { closeResolve = resolve; });
  const incoming: { raw: string; bytes: number }[] = [];
  let incomingBytes = 0;
  let deliveredBytes = 0; let delivered = false;
  let receiver: { resolve(raw: string | null): void; reject(error: Error): void } | undefined;
  const writes: Write[] = []; let active: Write | undefined; let writeBytes = 0;
  const header = Buffer.alloc(4); let headerUsed = 0; let body: Buffer | undefined; let bodyUsed = 0;
  const pendingChunks: Buffer[] = []; let pendingChunkBytes = 0; let pendingFrameSize: number | undefined;
  let paused = false; let eof = false;
  let timer: ReturnType<typeof setTimeout>;
  let stallTimer: ReturnType<typeof setTimeout> | undefined;
  const clearStallTimer = () => {
    if (stallTimer !== undefined) { clearTimeout(stallTimer); stallTimer = undefined; }
  };
  const armStallTimer = () => {
    clearStallTimer();
    stallTimer = setTimeout(() => stop(new AcpChannelError("capacity")), backpressureTimeoutMs);
  };
  const hasInboundCapacity = (size: number) =>
    incoming.length + Number(delivered) < QUEUE_FRAMES && incomingBytes + size <= QUEUE_BYTES;
  const pauseInbound = () => {
    if (!paused) {
      paused = true;
      socket.pause();
      armStallTimer();
    }
  };
  const settleReceiver = () => {
    const pending = receiver; receiver = undefined;
    if (pending) { if (failure) pending.reject(failure); else pending.resolve(null); }
  };
  const stop = (error?: AcpChannelError, discard = true) => {
    if (closed) return;
    closed = true; failure = error; clearTimeout(timer); clearStallTimer(); signal?.removeEventListener("abort", abort);
    if (discard) { incoming.length = 0; incomingBytes = 0; deliveredBytes = 0; delivered = false; }
    pendingChunks.length = 0; pendingChunkBytes = 0; pendingFrameSize = undefined; paused = false;
    body = undefined;
    const rejection = error ?? new AcpChannelError("closed");
    if (!opened) openReject(rejection);
    active?.reject(rejection); active = undefined;
    for (const pending of writes.splice(0)) pending.reject(rejection);
    writeBytes = 0; settleReceiver(); socket.destroy();
  };
  const abort = () => stop(new AcpChannelError("aborted"));
  const finishEofIfDrained = () => {
    if (closed || !eof || pendingChunks.length || paused) return;
    if (opened && !headerUsed && !body && pendingFrameSize === undefined) stop(undefined, false);
    else stop(new AcpChannelError("protocol"));
  };
  const pump = () => {
    if (closed || active || !writes.length) return;
    const job = writes.shift()!; active = job;
    socket.write(job.bytes, error => {
      if (active !== job) return;
      active = undefined; writeBytes -= job.bytes.length;
      if (error) { job.reject(new AcpChannelError("unavailable")); stop(new AcpChannelError("unavailable")); }
      else { job.resolve(); pump(); }
    });
  };
  const accept = (bytes: Buffer) => {
    let raw: string;
    try { raw = decoder.decode(bytes); } catch { throw new AcpChannelError("protocol"); }
    if (!opened) {
      profile = validateAck(raw, request.requestId, selector, seam);
      opened = true; clearTimeout(timer); openResolve(); return;
    }
    try { parseAcpWire(raw); } catch { throw new AcpChannelError("protocol"); }
    const waiting = receiver; receiver = undefined;
    if (waiting) { deliveredBytes = bytes.length; delivered = true; incomingBytes += bytes.length; waiting.resolve(raw); }
    else {
      if (incoming.length + Number(delivered) >= QUEUE_FRAMES || incomingBytes + bytes.length > QUEUE_BYTES) throw new AcpChannelError("capacity");
      incoming.push({ raw, bytes: bytes.length }); incomingBytes += bytes.length;
    }
  };
  const drainPending = () => {
    if (closed) return;
    try {
      while (!closed) {
        if (pendingFrameSize !== undefined) {
          if (!hasInboundCapacity(pendingFrameSize)) {
            pauseInbound();
            return;
          }
          body = Buffer.allocUnsafe(pendingFrameSize); bodyUsed = 0; pendingFrameSize = undefined;
        }
        const chunk = pendingChunks[0];
        if (!chunk) {
          if (paused) {
            paused = false;
            clearStallTimer();
            if (!eof) socket.resume();
          }
          finishEofIfDrained();
          return;
        }
        let offset = 0;
        let blocked = false;
        while (offset < chunk.length && !closed) {
          if (!body) {
            const count = Math.min(4 - headerUsed, chunk.length - offset);
            chunk.copy(header, headerUsed, offset, offset + count); headerUsed += count; offset += count;
            if (headerUsed !== 4) continue;
            const size = header.readUInt32BE(0); headerUsed = 0;
            const max = opened ? FRAME_BYTES : ACK_BYTES;
            if (!size || size > max) throw new AcpChannelError("protocol");
            if (opened && !hasInboundCapacity(size)) {
              pendingFrameSize = size;
              blocked = true;
              break;
            }
            body = Buffer.allocUnsafe(size); bodyUsed = 0;
          }
          const count = Math.min(body.length - bodyUsed, chunk.length - offset);
          chunk.copy(body, bodyUsed, offset, offset + count); bodyUsed += count; offset += count;
          if (bodyUsed === body.length) { const complete = body; body = undefined; accept(complete); }
        }
        if (offset >= chunk.length) {
          pendingChunks.shift();
          pendingChunkBytes -= chunk.length;
        } else if (offset > 0) {
          pendingChunks[0] = chunk.subarray(offset);
          pendingChunkBytes -= offset;
        }
        if (blocked) {
          pauseInbound();
          return;
        }
      }
    } catch (error) { stop(error instanceof AcpChannelError ? error : new AcpChannelError("protocol")); }
  };
  const channel: DaemonAcpChannel = {
    get profile() { return profile; },
    async send(raw) {
      if (closed) throw failure ?? new AcpChannelError("closed");
      parseAcpWire(raw);
      const size = Buffer.byteLength(raw);
      if (size > FRAME_BYTES || writeBytes + size + 4 > QUEUE_BYTES || writes.length + Number(Boolean(active)) >= QUEUE_FRAMES) throw new AcpChannelError("capacity");
      const bytes = Buffer.allocUnsafe(size + 4); bytes.writeUInt32BE(size); bytes.write(raw, 4, "utf8");
      writeBytes += bytes.length;
      return new Promise<void>((resolve, reject) => { writes.push({ bytes, resolve, reject }); pump(); });
    },
    async receive() {
      if (failure) throw failure;
      incomingBytes -= deliveredBytes; deliveredBytes = 0; delivered = false;
      const next = incoming.shift();
      if (next) {
        deliveredBytes = next.bytes; delivered = true;
        if (paused) { armStallTimer(); drainPending(); }
        return next.raw;
      }
      if (paused) {
        armStallTimer();
        drainPending();
        const drained = incoming.shift();
        if (drained) {
          deliveredBytes = drained.bytes; delivered = true;
          if (paused) drainPending();
          return drained.raw;
        }
      }
      if (failure) throw failure;
      if (closed) return null;
      if (receiver) throw new AcpChannelError("capacity");
      return new Promise<string | null>((resolve, reject) => { receiver = { resolve, reject }; });
    },
    async close() { incoming.length = 0; incomingBytes = 0; deliveredBytes = 0; delivered = false; stop(); await joined; },
  };
  socket.on("data", chunk => {
    if (closed || !chunk.length) return;
    if (pendingChunkBytes + chunk.length > QUEUE_BYTES) {
      stop(new AcpChannelError("capacity"));
      return;
    }
    pendingChunks.push(chunk);
    pendingChunkBytes += chunk.length;
    drainPending();
  });
  socket.once("error", () => stop(new AcpChannelError("unavailable")));
  socket.once("end", () => {
    eof = true;
    finishEofIfDrained();
  });
  socket.once("close", () => {
    if (!closed && eof && (pendingChunks.length > 0 || pendingFrameSize !== undefined || incoming.length > 0)) {
      closeResolve();
      return;
    }
    stop();
    closeResolve();
  });
  timer = setTimeout(() => stop(new AcpChannelError("timeout")), timeoutMs);
  signal?.addEventListener("abort", abort, { once: true }); if (signal?.aborted) abort();
  if (!closed) {
    const raw = Buffer.from(JSON.stringify(request));
    if (raw.length > ACK_BYTES) { stop(new AcpChannelError("invalid_ack")); }
    else {
      const bytes = Buffer.allocUnsafe(raw.length + 4); bytes.writeUInt32BE(raw.length); raw.copy(bytes, 4);
      socket.write(bytes, error => { if (error) stop(new AcpChannelError("unavailable")); });
    }
  }
  try { await ready; if (failure) throw failure; return channel; }
  catch (error) { await joined; throw error; }
}

function validateAck(raw: string, requestId: string, selector: AcpChannelSelector, seam: boolean): AcpChannelProfile {
  // The ACK is bounded, server-owned metadata, never an arbitrary ACP payload.
  const invalid = (rpcErrorCode?: number): never => { throw new AcpChannelError("invalid_ack", rpcErrorCode); };
  const unsupported = (): never => { throw new AcpChannelError("context_aliases_unsupported"); };
  let ack: any;
  try { ack = JSON.parse(raw); } catch { return invalid(); }
  if (seam && ack?.version === 1 && ack.requestId === requestId && ack.error?.code === OPEN_FIELD_REFUSED) return unsupported();
  if (!ack || ack.version !== 1 || ack.requestId !== requestId || ack.error || !ack.result) {
    return invalid(typeof ack?.error?.code === "number" ? ack.error.code : undefined);
  }
  const value = ack.result; const target = value.target; const limits = value.limits;
  if (value.version !== 1 || value.protocolVersion !== 1 || value.access !== "control" || value.framing !== "u32be-jsonrpc" ||
      !["native-acp", "structured-bridge"].includes(value.backend) || !target ||
      target.agentId !== selector.agentId || target.runtimeId !== selector.runtimeId || target.sessionId !== selector.sessionId ||
      (target.conversationId !== null && typeof target.conversationId !== "string") ||
      (typeof target.conversationId === "string" && (!target.conversationId.trim() || /\p{Cc}/u.test(target.conversationId))) ||
      (selector.conversationId !== undefined && selector.conversationId !== target.conversationId) ||
      !Array.isArray(value.sendMethods) || !value.sendMethods.every((s: unknown) => typeof s === "string") ||
      !Array.isArray(value.limitations) || !value.limitations.every((s: unknown) => typeof s === "string") ||
      value.profile?.protocolVersion !== 1 || !Number.isSafeInteger(value.profile?.liveBufferCapacity) || value.profile.liveBufferCapacity <= 0 ||
      !limits || limits.maxFrameBytes !== FRAME_BYTES || limits.queuedFramesPerDirection !== QUEUE_FRAMES ||
      limits.maxIngressQueuedBytes !== QUEUE_BYTES || limits.maxEgressQueuedBytes !== QUEUE_BYTES) return invalid();
  let nativeConnection: string | undefined; let backendId: string | undefined;
  if (seam) {
    // Structured bridges have no native context-descriptor seam; accept their legacy ACK only when
    // all seam fields are absent. Native ACP (or any partial/malformed seam fields) fails closed.
    const seamPresent = value[ACP_SEAM_ACK_FIELD] !== undefined
      || value[ACP_SEAM_ACK_CONNECTION_FIELD] !== undefined
      || value[ACP_SEAM_ACK_BACKEND_FIELD] !== undefined;
    if (value.backend !== "structured-bridge" || seamPresent) {
      nativeConnection = value[ACP_SEAM_ACK_CONNECTION_FIELD]; backendId = value[ACP_SEAM_ACK_BACKEND_FIELD];
      if (value[ACP_SEAM_ACK_FIELD] !== ACP_SEAM_ACK_VERSION || !seamText(nativeConnection) || !seamText(backendId)) return unsupported();
    }
  }
  return Object.freeze({ target: Object.freeze({ ...selector, ...(target.conversationId === null ? {} : { conversationId: target.conversationId }) }),
    sendMethods: Object.freeze([...value.sendMethods]), limitations: Object.freeze([...value.limitations]), backend: value.backend,
    ...(nativeConnection === undefined ? {} : { descriptorSeam: Object.freeze({ nativeConnection, backendId: backendId! }) }) });
}
