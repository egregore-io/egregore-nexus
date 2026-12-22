import { readFile } from "node:fs/promises";
import net, { type Socket } from "node:net";
import { connectLocalIpcSocket } from "../daemon/pipeConnect";
import path from "node:path";
import type { Client } from "@libsql/client";
import type { WebSocket } from "ws";

import { resolveNexusHome } from "@server/daemon/ipc";
import type { GatewayCallerIdentity } from "@server/api/http";
import { isLocalOperatorCaller } from "@server/auth/webAuthMode";
import { isOwnerPasskeyCaller } from "@server/devices/auth";
import { isPrivilegedAgent } from "@server/permissions/authorize";
import { sharedDeviceSessionHub, type DeviceSessionHub } from "@server/devices/sessionHub";
import { isDeviceSessionStillActive } from "@server/devices/store";
import { Kind, Locality, Tier } from "@shared/types";
import type { PeerLinkManager } from "@server/peer/manager";
import {
  authorizeOriginRemoteSessionCaller,
  PEER_SESSION_STREAM_KINDS,
  resolveRemoteSessionTarget,
} from "@server/peer/sessionProxy";

const FRAME_AUTH = 0x01;
const FRAME_INPUT = 0x02;
const FRAME_RESIZE = 0x03;
const FRAME_HELLO = 0x10;
const FRAME_OUTPUT = 0x11;
const FRAME_ERROR = 0x7f;
const MAX_FRAME_LEN = 16 * 1024 * 1024;
const MAX_INPUT_CHUNK_BYTES = 256 * 1024;

export interface LocalTerminalManifest {
  sessionId: string;
  path: string;
  token: string;
}

export interface LocalTerminalBridgeCallbacks {
  onHello?: (sessionId: string) => void;
  onOutput?: (chunk: Buffer) => void;
  onResize?: (cols: number, rows: number) => void;
  onExit?: (message?: string) => void;
  onError?: (message: string, code?: string) => void;
}

const STRICT_BASE64_RE = /^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/;

export function decodeStrictBase64(raw: unknown, maxBytes = MAX_INPUT_CHUNK_BYTES): Buffer | null {
  if (typeof raw !== "string") return null;
  if (raw.length === 0) return Buffer.alloc(0);
  if (raw.length % 4 !== 0 || !STRICT_BASE64_RE.test(raw)) return null;
  const approxBytes = (raw.length / 4) * 3;
  if (approxBytes > maxBytes + 2) return null;
  const buf = Buffer.from(raw, "base64");
  if (buf.length > maxBytes) return null;
  return buf;
}

export function validateTerminalDimensions(
  cols: unknown,
  rows: unknown,
): { cols: number; rows: number } | null {
  if (typeof cols !== "number" || typeof rows !== "number") return null;
  if (!Number.isFinite(cols) || !Number.isFinite(rows)) return null;
  const c = Math.trunc(cols);
  const r = Math.trunc(rows);
  if (c < 1 || c > 65535 || r < 1 || r > 65535) return null;
  return { cols: c, rows: r };
}

export interface LocalTerminalBridgeHandle {
  sendInput: (chunk: Buffer) => void;
  sendResize: (cols: number, rows: number) => void;
  close: () => void;
}

function safeSessionId(sessionId: string): string {
  return sessionId.replace(/[/:.]/g, "-");
}

function encodeFrame(kind: number, payload: Buffer): Buffer {
  const header = Buffer.allocUnsafe(5);
  header.writeUInt8(kind, 0);
  header.writeUInt32BE(payload.length, 1);
  return Buffer.concat([header, payload]);
}

export async function readLocalTerminalManifest(
  sessionId: string,
  options: { nexusHome?: string; manifestDir?: string } = {},
): Promise<LocalTerminalManifest | null> {
  const manifestDir =
    options.manifestDir?.trim() ||
    process.env.NEXUS_TERMINAL_MANIFEST_DIR?.trim() ||
    path.join(options.nexusHome ?? resolveNexusHome(), "terminal-endpoints");
  const filePath = path.join(manifestDir, `${safeSessionId(sessionId)}.json`);
  try {
    const raw = await readFile(filePath, "utf8");
    const parsed = JSON.parse(raw) as Record<string, unknown>;
    if (
      typeof parsed.session_id !== "string" ||
      parsed.session_id !== sessionId ||
      typeof parsed.path !== "string" ||
      !parsed.path.trim() ||
      typeof parsed.token !== "string" ||
      !parsed.token.trim()
    ) {
      return null;
    }
    return {
      sessionId,
      path: parsed.path,
      token: parsed.token,
    };
  } catch {
    return null;
  }
}

export async function connectLocalTerminalSocket(
  sessionId: string,
  callbacks: LocalTerminalBridgeCallbacks,
  options: { nexusHome?: string; manifestDir?: string; signal?: AbortSignal } = {},
): Promise<LocalTerminalBridgeHandle> {
  const manifest = await readLocalTerminalManifest(sessionId, options);
  if (!manifest) {
    throw Object.assign(new Error(`terminal socket unavailable for session ${sessionId}`), {
      code: "terminal_unavailable",
      status: 404,
    });
  }

  const sock: Socket = await connectLocalIpcSocket(manifest.path, {
    signal: options.signal,
  });
  let closed = false;
  let sawHello = false;
  let authSent = false;
  const pendingOutbound: Buffer[] = [];
  let buffer = Buffer.alloc(0);

  const cleanup = () => {
    if (closed) return;
    closed = true;
    pendingOutbound.length = 0;
    options.signal?.removeEventListener("abort", cleanup);
    try {
      sock.destroy();
    } catch {
      // ignore
    }
  };

  if (options.signal) {
    if (options.signal.aborted) {
      cleanup();
      throw Object.assign(new Error("aborted"), { code: "aborted", status: 499 });
    }
    options.signal.addEventListener("abort", cleanup, { once: true });
  }

  if (!closed) {
    sock.write(encodeFrame(FRAME_AUTH, Buffer.from(manifest.token, "utf8")));
    authSent = true;
    while (pendingOutbound.length > 0 && !closed && sock.writable) {
      const next = pendingOutbound.shift()!;
      sock.write(next);
    }
  }

  sock.on("data", (chunk: Buffer) => {
    if (closed) return;
    buffer = buffer.length === 0 ? Buffer.from(chunk) : Buffer.concat([buffer, chunk]);
    while (buffer.length >= 5) {
      const kind = buffer.readUInt8(0);
      const len = buffer.readUInt32BE(1);
      if (len > MAX_FRAME_LEN) {
        callbacks.onError?.(`terminal frame too large: ${len}`, "protocol_error");
        cleanup();
        return;
      }
      if (buffer.length < 5 + len) break;
      const payload = Buffer.from(buffer.subarray(5, 5 + len));
      buffer = buffer.subarray(5 + len);
      if (kind === FRAME_HELLO) {
        sawHello = true;
        callbacks.onHello?.(payload.toString("utf8") || sessionId);
      } else if (kind === FRAME_OUTPUT) {
        callbacks.onOutput?.(payload);
      } else if (kind === FRAME_RESIZE && payload.length >= 4) {
        const cols = payload.readUInt16BE(0);
        const rows = payload.readUInt16BE(2);
        if (cols >= 1 && rows >= 1) {
          callbacks.onResize?.(cols, rows);
        }
      } else if (kind === FRAME_ERROR) {
        callbacks.onError?.(payload.toString("utf8") || "terminal error", "terminal_error");
      }
    }
  });

  sock.on("error", (err) => {
    if (closed) return;
    callbacks.onError?.(err.message || "terminal socket error", "terminal_io_error");
    cleanup();
  });

  sock.on("close", () => {
    if (closed) return;
    closed = true;
    pendingOutbound.length = 0;
    options.signal?.removeEventListener("abort", cleanup);
    if (!sawHello) {
      callbacks.onError?.("terminal socket closed before hello", "terminal_closed");
    } else {
      callbacks.onExit?.("terminal_closed");
    }
  });

  const enqueueOrWrite = (frame: Buffer) => {
    if (closed) return;
    if (!authSent) {
      if (pendingOutbound.length < 256) {
        pendingOutbound.push(frame);
      }
      return;
    }
    if (!sock.writable) return;
    sock.write(frame);
  };

  return {
    sendInput(chunk: Buffer) {
      if (closed || chunk.length === 0 || chunk.length > MAX_INPUT_CHUNK_BYTES) return;
      enqueueOrWrite(encodeFrame(FRAME_INPUT, chunk));
    },
    sendResize(cols: number, rows: number) {
      if (closed) return;
      const dims = validateTerminalDimensions(cols, rows);
      if (!dims) return;
      const payload = Buffer.allocUnsafe(4);
      payload.writeUInt16BE(dims.cols, 0);
      payload.writeUInt16BE(dims.rows, 2);
      enqueueOrWrite(encodeFrame(FRAME_RESIZE, payload));
    },
    close: cleanup,
  };
}

export interface TerminalWsHandlerOptions {
  caller?: GatewayCallerIdentity;
  isTunneled?: boolean;
  canonicalDb?: () => Promise<Client> | Client;
  peerLinkManager?: PeerLinkManager;
  nexusHome?: string;
  manifestDir?: string;
  deviceSessionHub?: DeviceSessionHub;
  now?: () => number;
}

function sendJson(ws: WebSocket, payload: Record<string, unknown>): void {
  if (ws.readyState === ws.OPEN) {
    ws.send(JSON.stringify(payload));
  }
}

function parseTerminalPathSessionId(pathname: string): string | null {
  const m = /^\/api\/v1\/agent-sessions\/([^/]+)\/terminal$/.exec(pathname);
  if (!m?.[1]) return null;
  try {
    const decoded = decodeURIComponent(m[1]).trim();
    return decoded || null;
  } catch {
    return null;
  }
}

export function isTerminalWsPath(pathname: string): boolean {
  return parseTerminalPathSessionId(pathname) !== null;
}

export function isAuthorizedLocalTerminalCaller(caller: GatewayCallerIdentity | undefined): boolean {
  if (!caller || !caller.name?.trim()) return false;
  if (caller.devicePrincipal) return false;
  if (isOwnerPasskeyCaller(caller)) return true;
  if (caller.locality === Locality.External || caller.access === "guest") return false;
  return (
    isLocalOperatorCaller(caller) ||
    (caller.tier === Tier.Admin && caller.kind === Kind.Human) ||
    // T-1296: a privileged agent attaches to a headed terminal with operator authority.
    isPrivilegedAgent(caller)
  );
}

export const isAuthorizedTerminalCaller = isAuthorizedLocalTerminalCaller;

/**
 * Owner-only interactive headed terminal WebSocket bridge (`/api/v1/agent-sessions/:sessionId/terminal`).
 *
 * Wire contract (matches Lens `terminalProvider.ts` <-> `terminal_socket.rs`):
 * - S->C: `{ t: "hello", sessionId, cols?, rows? }`, `{ t: "output", seq, chunk: base64 }`,
 *   `{ t: "resize", seq, cols, rows }`, `{ t: "exit", seq, code?, message? }`,
 *   `{ t: "error", message, code? }`.
 * - C->S: `{ t: "input", chunk: base64 }`, `{ t: "resize", cols, rows }`, `{ t: "detach" }`.
 */
export async function handleTerminalWs(
  ws: WebSocket,
  request: Request,
  options: TerminalWsHandlerOptions,
): Promise<void> {
  const url = new URL(request.url);
  const sessionId = parseTerminalPathSessionId(url.pathname);
  if (!sessionId) {
    sendJson(ws, { t: "error", code: "bad_request", message: "invalid terminal session path" });
    ws.close(4400, "bad_request");
    return;
  }

  if (
    options.caller?.devicePrincipal ||
    (options.isTunneled && !isOwnerPasskeyCaller(options.caller))
  ) {
    sendJson(ws, {
      t: "error",
      code: "forbidden",
      message: "interactive terminal attach is forbidden over remote device tunnels",
    });
    ws.close(4403, "forbidden");
    return;
  }

  if (!isAuthorizedLocalTerminalCaller(options.caller)) {
    sendJson(ws, {
      t: "error",
      code: "forbidden",
      message: "owner operator authority required for interactive terminal attach",
    });
    ws.close(4403, "forbidden");
    return;
  }

  const remoteNode = url.searchParams.get("node")?.trim() || undefined;
  const agentId = url.searchParams.get("agentId")?.trim() || undefined;
  let seq = 0;
  let closed = false;
  let unregisterDeviceHub: (() => void) | undefined;

  const closeWs = (code = 1000, reason = "closed") => {
    if (closed) return;
    closed = true;
    unregisterDeviceHub?.();
    unregisterDeviceHub = undefined;
    try {
      if (ws.readyState === ws.OPEN || ws.readyState === ws.CONNECTING) {
        ws.close(code, reason);
      }
    } catch {
      // ignore
    }
  };

  const ownerSession = options.caller?.ownerSession;
  if (ownerSession) {
    const hub = options.deviceSessionHub ?? sharedDeviceSessionHub;
    unregisterDeviceHub = hub.register(
      ownerSession.deviceId,
      (code, reason) => closeWs(code || 4403, reason || "device_revoked"),
      {
        sessionId: ownerSession.sessionId,
        expiresAt: ownerSession.expiresAt,
        idleTimeoutMs: ownerSession.idleTimeoutMs,
        now: options.now,
      },
    );
    if (options.canonicalDb) {
      const db = await Promise.resolve().then(() => options.canonicalDb!());
      const stillActive = await isDeviceSessionStillActive(
        db,
        ownerSession.sessionId,
        ownerSession.deviceId,
        ownerSession.policyRevision,
        undefined,
        { now: options.now?.(), idleTimeoutMs: ownerSession.idleTimeoutMs },
      ).catch(() => ({ active: false, reason: "device_revoked" }));
      if (!stillActive.active) {
        sendJson(ws, {
          t: "error",
          code: stillActive.reason ?? "device_revoked",
          message: "owner passkey session is no longer active",
        });
        closeWs(4403, stillActive.reason ?? "device_revoked");
        return;
      }
    }
  }

  const handleClientControl = (
    raw: string,
    actions: {
      onInput: (chunk: Buffer) => void;
      onResize: (cols: number, rows: number) => void;
      onDetach: () => void;
    },
  ) => {
    let frame: Record<string, unknown>;
    try {
      frame = JSON.parse(raw) as Record<string, unknown>;
    } catch {
      sendJson(ws, { t: "error", code: "bad_request", message: "invalid JSON terminal frame" });
      return;
    }
    if (frame.t === "input") {
      if (typeof frame.chunk !== "string") {
        sendJson(ws, { t: "error", code: "bad_request", message: "input.chunk must be base64 string" });
        return;
      }
      const buf = decodeStrictBase64(frame.chunk, MAX_INPUT_CHUNK_BYTES);
      if (buf === null) {
        sendJson(ws, { t: "error", code: "bad_request", message: "invalid or oversized base64 input chunk" });
        return;
      }
      actions.onInput(buf);
      return;
    }
    if (frame.t === "resize") {
      const dims = validateTerminalDimensions(Number(frame.cols), Number(frame.rows));
      if (!dims) {
        sendJson(ws, { t: "error", code: "bad_request", message: "invalid resize dimensions" });
        return;
      }
      actions.onResize(dims.cols, dims.rows);
      return;
    }
    if (frame.t === "detach") {
      actions.onDetach();
      return;
    }
    sendJson(ws, { t: "error", code: "bad_request", message: `unsupported terminal frame: ${String(frame.t)}` });
  };

  if (remoteNode) {
    const peerManager = options.peerLinkManager;
    const db = options.canonicalDb ? await Promise.resolve().then(() => options.canonicalDb!()) : undefined;
    if (!peerManager || !db) {
      sendJson(ws, { t: "error", code: "peer_unavailable", message: "peer link manager is unavailable" });
      closeWs(4503, "peer_unavailable");
      return;
    }
    const lookup = await resolveRemoteSessionTarget(db, {
      node: remoteNode,
      sessionId,
      agentId,
    }).catch(() => ({ notFound: `remote agent not found on node ${remoteNode}` }));
    if (!lookup || "notFound" in lookup) {
      sendJson(ws, {
        t: "error",
        code: "not_found",
        message: lookup && "notFound" in lookup ? lookup.notFound : "remote terminal session not found",
      });
      closeWs(4404, "not_found");
      return;
    }
    if (peerManager.currentLinkMode(lookup.target.node) !== "owner") {
      sendJson(ws, {
        t: "error",
        code: "forbidden",
        message: "interactive remote terminal attach is restricted to owner links",
      });
      closeWs(4403, "forbidden");
      return;
    }
    const originAuth = authorizeOriginRemoteSessionCaller(
      options.caller,
      peerManager.localNodeName,
      "session.terminal",
    );
    if (!originAuth.ok) {
      sendJson(ws, { t: "error", code: originAuth.code, message: originAuth.message });
      closeWs(originAuth.status === 401 ? 4401 : 4403, originAuth.code);
      return;
    }

    let peerStream: { streamId: string; send: (data: unknown) => void; close: (reason?: string) => void } | undefined;
    try {
      peerStream = peerManager.openStream(
        lookup.target.node,
        PEER_SESSION_STREAM_KINDS.terminal,
        {
          caller: originAuth.peerCaller,
          agentId: lookup.target.agentId,
          sessionId: lookup.target.sessionId,
          runtimeId: lookup.target.runtimeId,
          expectedSessionId: lookup.target.sessionId,
        },
        {
          onEvent: (raw) => {
            if (closed || !raw || typeof raw !== "object") return;
            const ev = raw as Record<string, unknown>;
            if (ev.t === "hello") {
              sendJson(ws, {
                t: "hello",
                sessionId: typeof ev.sessionId === "string" ? ev.sessionId : lookup.target.sessionId,
                ...(typeof ev.cols === "number" ? { cols: ev.cols } : {}),
                ...(typeof ev.rows === "number" ? { rows: ev.rows } : {}),
              });
            } else if (ev.t === "output" && typeof ev.chunk === "string") {
              seq += 1;
              sendJson(ws, { t: "output", seq, chunk: ev.chunk });
            } else if (ev.t === "resize" && typeof ev.cols === "number" && typeof ev.rows === "number") {
              seq += 1;
              sendJson(ws, { t: "resize", seq, cols: ev.cols, rows: ev.rows });
            } else if (ev.t === "exit") {
              seq += 1;
              sendJson(ws, {
                t: "exit",
                seq,
                ...(typeof ev.code === "number" ? { code: ev.code } : {}),
                ...(typeof ev.message === "string" ? { message: ev.message } : {}),
              });
              closeWs(1000, "remote_terminal_exit");
            } else if (ev.t === "error") {
              const code = typeof ev.code === "string" ? ev.code : "terminal_error";
              sendJson(ws, {
                t: "error",
                code,
                message: typeof ev.message === "string" ? ev.message : "remote terminal error",
              });
              closeWs(code === "forbidden" ? 4403 : 4502, code);
            }
          },
          onClose: (reason) => {
            if (closed) return;
            if (reason && reason.includes("forbidden")) {
              sendJson(ws, { t: "error", code: "forbidden", message: reason });
              closeWs(4403, "forbidden");
              return;
            }
            seq += 1;
            sendJson(ws, { t: "exit", seq, ...(reason ? { message: reason } : {}) });
            closeWs(1000, reason ?? "stream_closed");
          },
        },
      );
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      sendJson(ws, { t: "error", code: "peer_unreachable", message });
      closeWs(4503, "peer_unreachable");
      return;
    }

    const cleanup = () => {
      peerStream?.close("client_closed");
      closeWs(1000, "detached");
    };
    ws.on("close", cleanup);
    ws.on("error", cleanup);
    ws.on("message", (data) => {
      if (closed) return;
      handleClientControl(String(data), {
        onInput: (chunk) => peerStream?.send({ t: "input", chunk: chunk.toString("base64") }),
        onResize: (cols, rows) => peerStream?.send({ t: "resize", cols, rows }),
        onDetach: () => {
          peerStream?.send({ t: "detach" });
          cleanup();
        },
      });
    });
    return;
  }

  // Local headed terminal attach over the daemon's local terminal socket.
  const abort = new AbortController();
  let handle: LocalTerminalBridgeHandle;
  try {
    handle = await connectLocalTerminalSocket(
      sessionId,
      {
        onHello: (sid) => {
          sendJson(ws, { t: "hello", sessionId: sid });
        },
        onOutput: (chunk) => {
          seq += 1;
          sendJson(ws, { t: "output", seq, chunk: chunk.toString("base64") });
        },
        onResize: (cols, rows) => {
          seq += 1;
          sendJson(ws, { t: "resize", seq, cols, rows });
        },
        onExit: (message) => {
          seq += 1;
          sendJson(ws, { t: "exit", seq, ...(message ? { message } : {}) });
          closeWs(1000, message ?? "exit");
        },
        onError: (message, code) => {
          sendJson(ws, { t: "error", code: code ?? "terminal_error", message });
          closeWs(4502, code ?? "terminal_error");
        },
      },
      { nexusHome: options.nexusHome, manifestDir: options.manifestDir, signal: abort.signal },
    );
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    const code = (error as { code?: string })?.code ?? "terminal_unavailable";
    sendJson(ws, { t: "error", code, message });
    closeWs(4404, code);
    return;
  }

  const cleanup = () => {
    abort.abort();
    handle.close();
    closeWs(1000, "detached");
  };
  ws.on("close", cleanup);
  ws.on("error", cleanup);
  ws.on("message", (data) => {
    if (closed) return;
    handleClientControl(String(data), {
      onInput: (chunk) => handle.sendInput(chunk),
      onResize: (cols, rows) => handle.sendResize(cols, rows),
      onDetach: cleanup,
    });
  });
}
