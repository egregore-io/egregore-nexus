import { randomBytes, randomUUID } from "node:crypto";
import type { IncomingMessage, ServerResponse } from "node:http";
import {
  createServer as createNetServer,
  type AddressInfo,
  type Server as NetServer,
  type Socket as NetSocket,
} from "node:net";
import type { Duplex } from "node:stream";
import type { Client } from "@libsql/client";
import WebSocket, { WebSocketServer, type RawData } from "ws";

import { computeSpkiFingerprint, verifyNodeStatement } from "../peer/nodeIdentity";
import { authenticatePeerRelayMember } from "../peer/store";
import { startLensHeartbeat } from "./lensHeartbeat";
import {
  createLensOutboundQueue,
  LENS_PER_MESSAGE_DEFLATE,
  type LensOutboundQueue,
} from "./lensOutbound";
import { RelayBusHub } from "./relayBus";
import { endAfterDrain } from "./responseDrain";
import { MAX_CLIENT_HELLO_BYTES, parseTlsClientHello } from "./tlsSni";
import {
  buildTunnelPublicUrl,
  canonicalTunnelRegisterStatement,
  canonicalTunnelRotateStatement,
  DEFAULT_TUNNEL_AUTH_TIMEOUT_MS,
  DEFAULT_TUNNEL_HEARTBEAT_INTERVAL_MS,
  DEFAULT_TUNNEL_IDLE_TIMEOUT_MS,
  extractTunnelNodeIdFromHost,
  hasRawPathTraversal,
  inspectTunnelAuthHeaders,
  isAllowedTunnelHttpRoute,
  isAllowedTunnelWsPath,
  isHopByHopHeader,
  isValidTunnelNodeId,
  isValidTunnelPathAndQuery,
  MAX_CONCURRENT_STREAMS,
  MAX_REQ_BODY_BYTES,
  MAX_STREAM_BUFFER_BYTES,
  MAX_TCP_TUNNEL_CHUNK_BYTES,
  TCP_ACK_INTERVAL,
  TUNNEL_BACKPRESSURE_POLL_MS,
  TUNNEL_INTERACTIVE_CHUNK_BYTES,
  TUNNEL_WS_BULK_HIGH_WATER_BYTES,
  TUNNEL_WS_BULK_LOW_WATER_BYTES,
  TUNNEL_WS_INTERACTIVE_HIGH_WATER_BYTES,
  MAX_TUNNEL_CHUNK_BYTES,
  MAX_TUNNEL_FRAME_BYTES,
  parseTunnelFrame,
  readRequestHost,
  REMOTE_TUNNEL_WS_PATH,
  sanitizeTunneledRequestHeaders,
  sanitizeWsCloseCode,
  serializeTunnelFrame,
  stripPortFromHost,
  TUNNEL_CLOSE_AUTH_FAILED,
  TUNNEL_CLOSE_FORBIDDEN,
  TUNNEL_CLOSE_OVERFLOW,
  TUNNEL_CLOSE_REPLACED,
  TUNNEL_CLOSE_TIMEOUT,
  type TunnelFrame,
  type TunnelHeaderPair,
} from "./tunnelProtocol";

const SNI_PEEK_TIMEOUT_MS = 5_000;

export interface TunnelRelayOptions {
  db: () => Promise<Client> | Client;
  enabled?: boolean;
  requireToken?: boolean;
  publicUrl?: string;
  relayBaseHost?: string;
  sniListenPort?: number;
  sniListenHost?: string;
  now?: () => number;
  heartbeatIntervalMs?: number;
  idleTimeoutMs?: number;
  authTimeoutMs?: number;
}

interface PendingHttpStream {
  kind: "http";
  streamId: string;
  req: IncomingMessage;
  res: ServerResponse;
  headersSent: boolean;
  ended: boolean;
  bufferedBytes: number;
  cleanupListeners: () => void;
}

interface PendingWsStream {
  kind: "ws";
  streamId: string;
  ws: WebSocket;
  outbound?: LensOutboundQueue;
  opened: boolean;
  ended: boolean;
  earlyFrames: Array<{ isBinary: boolean; data: Buffer }>;
  earlyBufferedBytes: number;
}

interface PendingTcpStream {
  written: number;
  reportClose(reason: string): void;
  kind: "tcp";
  streamId: string;
  socket: NetSocket;
  ended: boolean;
  cleanupListeners: () => void;
}

type TunnelStream = PendingHttpStream | PendingWsStream | PendingTcpStream;

interface ActiveTunnel {
  nodeId: string;
  keyEpoch: number;
  publicUrl: string;
  ws: WebSocket;
  lastActivityAt: number;
  streams: Map<string, TunnelStream>;
  closed: boolean;
}

export interface TunnelRelayStats {
  enabled: boolean;
  requestsPerMinute: number;
  activeTunnels: number;
  bytesIn: number;
  bytesOut: number;
  refusedCount: number;
  failedCount: number;
}

export function emptyTunnelRelayStats(enabled = false): TunnelRelayStats {
  return {
    enabled,
    requestsPerMinute: 0,
    activeTunnels: 0,
    bytesIn: 0,
    bytesOut: 0,
    refusedCount: 0,
    failedCount: 0,
  };
}

export class TunnelRelay {
  readonly enabled: boolean;
  readonly requireToken: boolean;
  private readonly getDb: () => Promise<Client> | Client;
  private readonly now: () => number;
  private readonly publicUrl?: string;
  private readonly relayBaseHost?: string;
  private readonly heartbeatIntervalMs: number;
  private readonly idleTimeoutMs: number;
  private readonly authTimeoutMs: number;

  private readonly tunnelWss?: WebSocketServer;
  private readonly clientWss?: WebSocketServer;
  private readonly lensClientWss?: WebSocketServer;
  private readonly sniListenPort?: number;
  private readonly sniListenHost: string;
  private sniServer?: NetServer;
  private readonly pendingSniSockets = new Set<NetSocket>();
  private readonly tunnels = new Map<string, ActiveTunnel>();
  private readonly pendingAuthSockets = new Set<WebSocket>();
  private readonly requestTimestamps: number[] = [];
  private totalBytesIn = 0;
  private totalBytesOut = 0;
  private refusedCount = 0;
  private failedCount = 0;
  private sweepTimer?: ReturnType<typeof setInterval>;
  private readonly relayBus?: RelayBusHub;
  private stopped = false;

  constructor(options: TunnelRelayOptions) {
    this.enabled =
      options.enabled ??
      (process.env.NEXUS_PEER_RELAY === "1" || process.env.NEXUS_REMOTE_TUNNEL === "1");
    this.requireToken =
      options.requireToken ?? process.env.NEXUS_REMOTE_TUNNEL_REQUIRE_TOKEN === "1";
    this.getDb = options.db;
    this.now = options.now ?? Date.now;
    const configuredPublic =
      options.publicUrl?.trim() ||
      process.env.NEXUS_PUBLIC_URL?.trim() ||
      process.env.NEXUS_WEB_PUBLIC_URL?.trim() ||
      undefined;
    this.publicUrl = configuredPublic;
    this.relayBaseHost = resolveRelayBaseHost(options.relayBaseHost, configuredPublic);
    this.sniListenPort =
      options.sniListenPort ?? parseOptionalSniPort(process.env.NEXUS_REMOTE_TUNNEL_SNI_PORT);
    this.sniListenHost =
      options.sniListenHost?.trim() ||
      process.env.NEXUS_REMOTE_TUNNEL_SNI_HOST?.trim() ||
      "0.0.0.0";
    this.heartbeatIntervalMs = Math.max(
      100,
      options.heartbeatIntervalMs ?? DEFAULT_TUNNEL_HEARTBEAT_INTERVAL_MS,
    );
    this.idleTimeoutMs = Math.max(500, options.idleTimeoutMs ?? DEFAULT_TUNNEL_IDLE_TIMEOUT_MS);
    this.authTimeoutMs = Math.max(200, options.authTimeoutMs ?? DEFAULT_TUNNEL_AUTH_TIMEOUT_MS);

    if (this.enabled) {
      this.tunnelWss = new WebSocketServer({
        noServer: true,
        maxPayload: MAX_TUNNEL_FRAME_BYTES,
      });
      this.clientWss = new WebSocketServer({
        noServer: true,
        maxPayload: MAX_TUNNEL_FRAME_BYTES,
      });
      this.lensClientWss = new WebSocketServer({
        noServer: true,
        maxPayload: MAX_TUNNEL_FRAME_BYTES,
        perMessageDeflate: LENS_PER_MESSAGE_DEFLATE,
      });
      this.relayBus = new RelayBusHub({
        db: this.getDb,
        enabled: true,
        requireToken: this.requireToken,
        authTimeoutMs: this.authTimeoutMs,
      });
    }
  }

  async handleRelayBusUpgrade(req: IncomingMessage, socket: Duplex, head: Buffer): Promise<void> {
    if (!this.relayBus) {
      socket.write("HTTP/1.1 404 Not Found\r\nConnection: close\r\nContent-Length: 0\r\n\r\n");
      socket.destroy();
      return;
    }
    await this.relayBus.handleUpgrade(req, socket, head);
  }

  revokeMember(memberId: string): void {
    this.relayBus?.revokeMember(memberId);
  }

  async start(): Promise<void> {
    if (!this.enabled) return;
    this.stopped = false;
    this.ensureSweepTimer();
    if (this.sniListenPort !== undefined && !this.sniServer) {
      const server = createNetServer((socket) => {
        this.onSniConnection(socket);
      });
      this.sniServer = server;
      await new Promise<void>((resolve, reject) => {
        const onErr = (err: Error) => {
          server.removeListener("listening", onListening);
          this.sniServer = undefined;
          reject(err);
        };
        const onListening = () => {
          server.removeListener("error", onErr);
          resolve();
        };
        server.once("error", onErr);
        server.once("listening", onListening);
        server.listen(this.sniListenPort, this.sniListenHost);
      });
    }
  }

  async stop(): Promise<void> {
    this.stopped = true;
    if (this.sweepTimer) {
      clearInterval(this.sweepTimer);
      this.sweepTimer = undefined;
    }
    if (!this.enabled) return;

    for (const sock of [...this.pendingSniSockets]) {
      this.pendingSniSockets.delete(sock);
      if (!sock.destroyed) sock.destroy();
    }

    const closers: Promise<void>[] = [];
    for (const ws of [...this.pendingAuthSockets]) {
      this.pendingAuthSockets.delete(ws);
      closers.push(closeWsQuietly(ws, 1001, "relay shutdown"));
    }
    for (const tunnel of [...this.tunnels.values()]) {
      this.teardownTunnel(tunnel, 1001, "relay shutdown", closers);
    }
    await Promise.allSettled(closers);
    const activeSniServer = this.sniServer;
    this.sniServer = undefined;
    await Promise.allSettled([
      activeSniServer
        ? new Promise<void>((resolve) => activeSniServer.close(() => resolve()))
        : Promise.resolve(),
      this.tunnelWss
        ? new Promise<void>((resolve) => this.tunnelWss!.close(() => resolve()))
        : Promise.resolve(),
      this.clientWss
        ? new Promise<void>((resolve) => this.clientWss!.close(() => resolve()))
        : Promise.resolve(),
      this.lensClientWss
        ? new Promise<void>((resolve) => this.lensClientWss!.close(() => resolve()))
        : Promise.resolve(),
      this.relayBus ? this.relayBus.stop() : Promise.resolve(),
    ]);
  }

  sniListenAddress(): { host: string; port: number } | null {
    if (!this.sniServer || !this.sniServer.listening) return null;
    const addr = this.sniServer.address();
    if (!addr || typeof addr === "string") return null;
    return { host: addr.address, port: addr.port };
  }

  isRelayBlindEnabled(): boolean {
    return Boolean(this.enabled && !this.stopped && this.sniServer?.listening);
  }

  getConnectedNodeIds(): string[] {
    return [...this.tunnels.keys()];
  }

  isNodeConnected(nodeId: string): boolean {
    return this.tunnels.has(nodeId);
  }

  private recordRequest(): void {
    const nowMs = this.now();
    this.requestTimestamps.push(nowMs);
    const cutoff = nowMs - 60_000;
    while (this.requestTimestamps.length > 0 && this.requestTimestamps[0]! < cutoff) {
      this.requestTimestamps.shift();
    }
  }

  getStats(): TunnelRelayStats {
    const cutoff = this.now() - 60_000;
    while (this.requestTimestamps.length > 0 && this.requestTimestamps[0]! < cutoff) {
      this.requestTimestamps.shift();
    }
    return {
      enabled: this.enabled,
      requestsPerMinute: this.requestTimestamps.length,
      activeTunnels: this.tunnels.size,
      bytesIn: this.totalBytesIn,
      bytesOut: this.totalBytesOut,
      refusedCount: this.refusedCount,
      failedCount: this.failedCount,
    };
  }

  matchesSubdomainRequest(req: IncomingMessage): boolean {
    if (!this.enabled) return false;
    return extractTunnelNodeIdFromHost(readRequestHost(req), this.relayBaseHost) !== undefined;
  }

  async handleUpgrade(
    req: IncomingMessage,
    socket: Duplex,
    head: Buffer,
  ): Promise<void> {
    const onErr = () => undefined;
    socket.on("error", onErr);
    socket.once("close", () => socket.removeListener("error", onErr));

    if (!this.enabled || this.stopped || !this.tunnelWss) {
      rejectHttpUpgrade(socket, 404, "Not Found");
      return;
    }

    if (this.requireToken) {
      const token = extractBearerToken(req.headers.authorization);
      if (!token) {
        rejectHttpUpgrade(socket, 401, "Unauthorized");
        return;
      }
      try {
        const db = await this.getDb();
        const member = await authenticatePeerRelayMember(db, token);
        if (!member) {
          rejectHttpUpgrade(socket, 401, "Unauthorized");
          return;
        }
      } catch {
        rejectHttpUpgrade(socket, 503, "Service Unavailable");
        return;
      }
    }

    if (this.stopped || socket.destroyed || !socket.readable || !socket.writable) {
      return;
    }

    this.tunnelWss.handleUpgrade(req, socket, head, (ws) => {
      this.onTunnelControlSocket(ws, req);
    });
  }

  async handleSubdomainWsUpgrade(
    req: IncomingMessage,
    socket: Duplex,
    head: Buffer,
  ): Promise<boolean> {
    const hostResult = extractTunnelNodeIdFromHost(readRequestHost(req), this.relayBaseHost);
    if (hostResult === undefined) return false;
    if (!this.enabled || this.stopped || !this.clientWss) {
      rejectHttpUpgrade(socket, 404, "Not Found");
      return true;
    }
    if (hostResult === null) {
      rejectHttpUpgrade(socket, 404, "Not Found");
      return true;
    }

    const rawUrl = req.url ?? "/";
    if (!isValidTunnelPathAndQuery(rawUrl) || hasRawPathTraversal(rawUrl)) {
      rejectHttpUpgrade(socket, 403, "Forbidden");
      return true;
    }

    let pathname = "/";
    let pathAndQuery = "/";
    try {
      const parsed = new URL(rawUrl, "http://127.0.0.1");
      pathname = parsed.pathname;
      pathAndQuery = `${parsed.pathname}${parsed.search}`;
    } catch {
      rejectHttpUpgrade(socket, 400, "Bad Request");
      return true;
    }

    this.recordRequest();
    if (!isAllowedTunnelWsPath(pathname)) {
      this.refusedCount += 1;
      rejectHttpUpgrade(socket, 403, "Forbidden");
      return true;
    }

    const authCheck = inspectTunnelAuthHeaders(req.headers);
    if (authCheck.hasDisallowedAuth) {
      this.refusedCount += 1;
      rejectHttpUpgrade(socket, 403, "Forbidden");
      return true;
    }
    if (!authCheck.hasDeviceCred) {
      this.refusedCount += 1;
      rejectHttpUpgrade(socket, 401, "Unauthorized");
      return true;
    }

    const tunnel = this.tunnels.get(hostResult);
    if (!tunnel || tunnel.closed || tunnel.ws.readyState !== WebSocket.OPEN) {
      this.failedCount += 1;
      rejectHttpUpgrade(socket, 503, "Service Unavailable");
      return true;
    }
    if (tunnel.streams.size >= MAX_CONCURRENT_STREAMS) {
      this.failedCount += 1;
      rejectHttpUpgrade(socket, 503, "Service Unavailable");
      return true;
    }

    const remoteIp = extractClientIp(req);
    const proto = this.resolveRequestProto(req);
    const sanitizedHeaders = sanitizeTunneledRequestHeaders(req.headers, { isWebSocket: true });
    const rawProtocols = req.headers["sec-websocket-protocol"];
    const protocols = (Array.isArray(rawProtocols) ? rawProtocols.join(",") : rawProtocols ?? "")
      .split(",")
      .map((p) => p.trim())
      .filter(Boolean);

    const upgradeWss =
      pathname === "/lens/socket" && this.lensClientWss ? this.lensClientWss : this.clientWss;
    upgradeWss.handleUpgrade(req, socket, head, (clientWs) => {
      if (tunnel.closed || tunnel.ws.readyState !== WebSocket.OPEN) {
        void closeWsQuietly(clientWs, 1001, "tunnel unavailable");
        return;
      }
      if (tunnel.streams.size >= MAX_CONCURRENT_STREAMS) {
        void closeWsQuietly(clientWs, 1013, "too many concurrent streams");
        return;
      }
      const streamId = randomUUID();
      const stream: PendingWsStream = {
        kind: "ws",
        streamId,
        ws: clientWs,
        opened: false,
        ended: false,
        earlyFrames: [],
        earlyBufferedBytes: 0,
      };
      tunnel.streams.set(streamId, stream);

      // Framed mode terminates WebSocket here; node pings only reach
      // TunnelClient's in-process socket, not the phone.
      if (pathname === "/lens/socket") {
        startLensHeartbeat(clientWs);
        stream.outbound = createLensOutboundQueue(clientWs, {
          maxBytes: MAX_STREAM_BUFFER_BYTES,
          onOverflow: () => {
            if (stream.ended) return;
            stream.ended = true;
            tunnel.streams.delete(streamId);
            if (!tunnel.closed && tunnel.ws.readyState === WebSocket.OPEN) {
              sendTunnelFrame(tunnel.ws, {
                t: "ws.close",
                streamId,
                code: TUNNEL_CLOSE_OVERFLOW,
                reason: "client buffer overflow",
              });
            }
            void closeWsQuietly(clientWs, TUNNEL_CLOSE_OVERFLOW, "client buffer overflow");
          },
        });
      }
      clientWs.on("message", (data, isBinary) => {
        if (stream.ended || tunnel.closed) return;
        const buf = rawDataToBuffer(data);
        this.totalBytesIn += buf.length;
        if (!stream.opened) {
          if (stream.earlyBufferedBytes + buf.length > MAX_STREAM_BUFFER_BYTES) {
            stream.ended = true;
            tunnel.streams.delete(streamId);
            sendTunnelFrame(tunnel.ws, {
              t: "ws.close",
              streamId,
              code: TUNNEL_CLOSE_OVERFLOW,
              reason: "stream buffer overflow",
            });
            void closeWsQuietly(clientWs, TUNNEL_CLOSE_OVERFLOW, "stream buffer overflow");
            return;
          }
          stream.earlyFrames.push({ isBinary, data: buf });
          stream.earlyBufferedBytes += buf.length;
          return;
        }
        sendTunnelFrame(tunnel.ws, {
          t: "ws.frame",
          streamId,
          isBinary,
          dataB64: buf.toString("base64"),
        });
      });

      const onClientClose = (code: number, reason: Buffer) => {
        if (stream.ended) return;
        stream.ended = true;
        tunnel.streams.delete(streamId);
        if (!tunnel.closed && tunnel.ws.readyState === WebSocket.OPEN) {
          sendTunnelFrame(tunnel.ws, {
            t: "ws.close",
            streamId,
            code: sanitizeWsCloseCode(code),
            reason: reason.toString("utf8") || undefined,
          });
        }
      };

      clientWs.once("close", onClientClose);
      clientWs.on("error", () => {
        if (!stream.ended) {
          stream.ended = true;
          tunnel.streams.delete(streamId);
          if (!tunnel.closed && tunnel.ws.readyState === WebSocket.OPEN) {
            sendTunnelFrame(tunnel.ws, {
              t: "ws.close",
              streamId,
              code: 1011,
              reason: "client socket error",
            });
          }
        }
      });

      sendTunnelFrame(tunnel.ws, {
        t: "ws.open",
        streamId,
        pathAndQuery,
        headers: sanitizedHeaders,
        ...(protocols.length > 0 ? { protocols } : {}),
        remoteIp,
        proto,
      });
    });

    return true;
  }

  async handleHttpRequest(req: IncomingMessage, res: ServerResponse): Promise<boolean> {
    const hostResult = extractTunnelNodeIdFromHost(readRequestHost(req), this.relayBaseHost);
    if (hostResult === undefined) return false;
    if (!this.enabled || this.stopped) return false;

    if (hostResult === null) {
      writeJsonResponse(res, 404, {
        error: { code: "not_found", message: "invalid tunnel nodeId" },
      });
      return true;
    }

    const rawUrl = req.url ?? "/";
    if (!isValidTunnelPathAndQuery(rawUrl) || hasRawPathTraversal(rawUrl)) {
      writeJsonResponse(res, 403, {
        error: { code: "forbidden", message: "path traversal refused" },
      });
      return true;
    }

    let pathname = "/";
    let pathAndQuery = "/";
    try {
      const parsed = new URL(rawUrl, "http://127.0.0.1");
      pathname = parsed.pathname;
      pathAndQuery = `${parsed.pathname}${parsed.search}`;
    } catch {
      writeJsonResponse(res, 400, {
        error: { code: "bad_request", message: "invalid request URL" },
      });
      return true;
    }

    this.recordRequest();
    const method = (req.method ?? "GET").toUpperCase();
    if (!isAllowedTunnelHttpRoute(method, pathname)) {
      this.refusedCount += 1;
      writeJsonResponse(res, 403, {
        error: { code: "forbidden", message: "route is not reachable over remote tunnel" },
      });
      return true;
    }

    const tunnel = this.tunnels.get(hostResult);
    if (!tunnel || tunnel.closed || tunnel.ws.readyState !== WebSocket.OPEN) {
      this.failedCount += 1;
      writeJsonResponse(res, 503, {
        error: { code: "tunnel_offline", message: "target node tunnel is offline" },
      });
      return true;
    }
    if (tunnel.streams.size >= MAX_CONCURRENT_STREAMS) {
      this.failedCount += 1;
      writeJsonResponse(res, 503, {
        error: { code: "tunnel_overloaded", message: "too many concurrent tunnel streams" },
      });
      return true;
    }

    const contentLengthHeader = req.headers["content-length"];
    if (contentLengthHeader !== undefined) {
      const contentLength = Number(
        Array.isArray(contentLengthHeader) ? contentLengthHeader[0] : contentLengthHeader,
      );
      if (Number.isFinite(contentLength) && contentLength > MAX_REQ_BODY_BYTES) {
        writeJsonResponse(res, 413, {
          error: { code: "payload_too_large", message: "request body exceeds tunnel limit" },
        });
        return true;
      }
    }

    const hasBody = method !== "GET" && method !== "HEAD";
    const streamId = randomUUID();
    const sanitizedHeaders = sanitizeTunneledRequestHeaders(req.headers);
    const remoteIp = extractClientIp(req);
    const proto = this.resolveRequestProto(req);

    const abortStream = (reason: string) => {
      if (stream.ended) return;
      stream.ended = true;
      stream.cleanupListeners();
      tunnel.streams.delete(streamId);
      if (!tunnel.closed && tunnel.ws.readyState === WebSocket.OPEN) {
        sendTunnelFrame(tunnel.ws, {
          t: "http.req.abort",
          streamId,
          reason,
        });
      }
    };

    const onReqAborted = () => abortStream("client_aborted");
    const onResClose = () => {
      if (!res.writableFinished) {
        abortStream("client_disconnected");
      }
    };

    let receivedBytes = 0;
    const onReqData = (chunk: Buffer | string) => {
      if (stream.ended || tunnel.closed) return;
      const buf = typeof chunk === "string" ? Buffer.from(chunk) : chunk;
      receivedBytes += buf.length;
      this.totalBytesIn += buf.length;
      if (receivedBytes > MAX_REQ_BODY_BYTES) {
        abortStream("request_body_too_large");
        if (!res.headersSent && !res.destroyed) {
          writeJsonResponse(res, 413, {
            error: { code: "payload_too_large", message: "request body exceeds tunnel limit" },
          });
        }
        req.destroy();
        return;
      }
      for (let offset = 0; offset < buf.length; offset += MAX_TUNNEL_CHUNK_BYTES) {
        const slice = buf.subarray(offset, offset + MAX_TUNNEL_CHUNK_BYTES);
        sendTunnelFrame(tunnel.ws, {
          t: "http.req.body",
          streamId,
          chunkB64: slice.toString("base64"),
        });
      }
    };
    const onReqEnd = () => {
      if (stream.ended || tunnel.closed) return;
      sendTunnelFrame(tunnel.ws, { t: "http.req.end", streamId });
    };
    const onReqError = () => {
      abortStream("request_stream_error");
    };

    const stream: PendingHttpStream = {
      kind: "http",
      streamId,
      req,
      res,
      headersSent: false,
      ended: false,
      bufferedBytes: 0,
      cleanupListeners: () => {
        req.removeListener("aborted", onReqAborted);
        res.removeListener("close", onResClose);
        if (hasBody) {
          req.removeListener("data", onReqData);
          req.removeListener("end", onReqEnd);
          req.removeListener("error", onReqError);
        }
      },
    };

    tunnel.streams.set(streamId, stream);
    req.once("aborted", onReqAborted);
    res.once("close", onResClose);

    sendTunnelFrame(tunnel.ws, {
      t: "http.req.start",
      streamId,
      method,
      pathAndQuery,
      headers: sanitizedHeaders,
      remoteIp,
      proto,
      hasBody,
    });

    if (hasBody) {
      req.on("data", onReqData);
      req.once("end", onReqEnd);
      req.once("error", onReqError);
    }

    return true;
  }

  private onTunnelControlSocket(ws: WebSocket, upgradeReq: IncomingMessage): void {
    // Disable Nagle on the relay <-> desktop tunnel WebSocket TCP socket.
    const rawSocket = (ws as WebSocket & { _socket?: { setNoDelay?: (noDelay?: boolean) => void } })._socket;
    rawSocket?.setNoDelay?.(true);
    this.pendingAuthSockets.add(ws);
    const nonce = randomBytes(24).toString("base64url");
    let registeredTunnel: ActiveTunnel | undefined;
    let authFinished = false;

    const authTimer = setTimeout(() => {
      if (!authFinished) {
        authFinished = true;
        this.pendingAuthSockets.delete(ws);
        void closeWsQuietly(ws, TUNNEL_CLOSE_TIMEOUT, "tunnel registration timeout");
      }
    }, this.authTimeoutMs);

    const cleanupAuth = () => {
      clearTimeout(authTimer);
      this.pendingAuthSockets.delete(ws);
    };

    ws.on("error", () => {
      cleanupAuth();
      if (registeredTunnel) {
        this.teardownTunnel(registeredTunnel, 1001, "tunnel socket error");
      }
    });

    ws.once("close", () => {
      cleanupAuth();
      if (registeredTunnel) {
        this.teardownTunnel(registeredTunnel, 1001, "tunnel disconnected");
      }
    });

    ws.on("pong", () => {
      if (registeredTunnel) {
        registeredTunnel.lastActivityAt = this.now();
      }
    });

    ws.on("message", (raw) => {
      const frame = parseTunnelFrame(raw);
      if (!frame) {
        if (!registeredTunnel) {
          cleanupAuth();
          void closeWsQuietly(ws, TUNNEL_CLOSE_AUTH_FAILED, "invalid tunnel frame");
        }
        return;
      }

      if (!registeredTunnel) {
        if (frame.t !== "tunnel.register") {
          cleanupAuth();
          void closeWsQuietly(ws, TUNNEL_CLOSE_AUTH_FAILED, "expected tunnel.register");
          return;
        }
        void this.completeRegistration(ws, upgradeReq, nonce, frame)
          .then((tunnel) => {
            if (authFinished) {
              if (tunnel) this.teardownTunnel(tunnel, 1001, "tunnel auth closed");
              return;
            }
            authFinished = true;
            cleanupAuth();
            if (!tunnel) return;
            registeredTunnel = tunnel;
          })
          .catch(() => {
            authFinished = true;
            cleanupAuth();
            void closeWsQuietly(ws, TUNNEL_CLOSE_AUTH_FAILED, "registration failed");
          });
        return;
      }

      registeredTunnel.lastActivityAt = this.now();
      this.handleTunnelFrame(registeredTunnel, frame);
    });

    sendTunnelFrame(ws, { t: "tunnel.challenge", nonce });
  }

  private async completeRegistration(
    ws: WebSocket,
    upgradeReq: IncomingMessage,
    nonce: string,
    frame: Extract<TunnelFrame, { t: "tunnel.register" }>,
  ): Promise<ActiveTunnel | null> {
    if (this.stopped || ws.readyState !== WebSocket.OPEN) return null;

    const nodeId = typeof frame.nodeId === "string" ? frame.nodeId.trim().toLowerCase() : "";
    const keyEpoch = frame.keyEpoch;
    const publicKeySpkiB64 =
      typeof frame.publicKeySpkiB64 === "string" ? frame.publicKeySpkiB64.trim() : "";
    const signatureB64 = typeof frame.signatureB64 === "string" ? frame.signatureB64.trim() : "";
    const previousKeySignatureB64 =
      typeof frame.previousKeySignatureB64 === "string"
        ? frame.previousKeySignatureB64.trim()
        : undefined;

    if (
      !isValidTunnelNodeId(nodeId) ||
      !Number.isSafeInteger(keyEpoch) ||
      keyEpoch < 1 ||
      !publicKeySpkiB64 ||
      !signatureB64
    ) {
      await closeWsQuietly(ws, TUNNEL_CLOSE_AUTH_FAILED, "invalid tunnel registration payload");
      return null;
    }

    let fingerprint: string;
    try {
      fingerprint = computeSpkiFingerprint(publicKeySpkiB64);
    } catch {
      await closeWsQuietly(ws, TUNNEL_CLOSE_AUTH_FAILED, "invalid node public key");
      return null;
    }

    const statement = canonicalTunnelRegisterStatement({ nodeId, keyEpoch, nonce });
    if (!verifyNodeStatement(statement, signatureB64, publicKeySpkiB64)) {
      await closeWsQuietly(ws, TUNNEL_CLOSE_AUTH_FAILED, "invalid node signature");
      return null;
    }

    const db = await this.getDb();
    const now = this.now();
    const pinned = await this.verifyAndPinNodeIdentity(db, {
      nodeId,
      fingerprint,
      publicKeySpkiB64,
      keyEpoch,
      nonce,
      previousKeySignatureB64,
      now,
    });
    if (!pinned.ok) {
      await closeWsQuietly(ws, TUNNEL_CLOSE_AUTH_FAILED, pinned.reason);
      return null;
    }

    if (this.stopped || ws.readyState !== WebSocket.OPEN) return null;

    const existing = this.tunnels.get(nodeId);
    if (existing) {
      this.teardownTunnel(existing, TUNNEL_CLOSE_REPLACED, "replaced by newer tunnel connection");
    }

    const baseRelayUrl = this.resolveBaseRelayUrlForUpgrade(upgradeReq);
    const assignedPublicUrl = buildTunnelPublicUrl(baseRelayUrl, nodeId);

    const tunnel: ActiveTunnel = {
      nodeId,
      keyEpoch,
      publicUrl: assignedPublicUrl,
      ws,
      lastActivityAt: now,
      streams: new Map(),
      closed: false,
    };
    this.tunnels.set(nodeId, tunnel);

    sendTunnelFrame(ws, {
      t: "tunnel.registered",
      nodeId,
      publicUrl: assignedPublicUrl,
      heartbeatIntervalMs: this.heartbeatIntervalMs,
      ...(this.isRelayBlindEnabled() ? { relayBlind: true } : {}),
    });

    return tunnel;
  }

  private async verifyAndPinNodeIdentity(
    db: Client,
    params: {
      nodeId: string;
      fingerprint: string;
      publicKeySpkiB64: string;
      keyEpoch: number;
      nonce: string;
      previousKeySignatureB64?: string;
      now: number;
    },
  ): Promise<{ ok: true } | { ok: false; reason: string }> {
    const tx = await db.transaction("write");
    let committed = false;
    try {
      const existing = await tx.execute({
        sql: `SELECT public_key_fingerprint, public_key_spki_b64, key_epoch
              FROM gateway_remote_tunnel_nodes
              WHERE node_id = ?
              LIMIT 1`,
        args: [params.nodeId],
      });
      const row = existing.rows[0];
      if (!row) {
        await tx.execute({
          sql: `INSERT INTO gateway_remote_tunnel_nodes
                  (node_id, public_key_fingerprint, public_key_spki_b64, key_epoch, first_seen_at, last_seen_at)
                VALUES (?, ?, ?, ?, 0, 0)`,
          args: [
            params.nodeId,
            params.fingerprint,
            params.publicKeySpkiB64,
            params.keyEpoch,
          ],
        });
      } else {
        const pinnedFingerprint = String(row.public_key_fingerprint);
        const pinnedSpkiB64 =
          typeof row.public_key_spki_b64 === "string" ? row.public_key_spki_b64 : "";
        const pinnedEpoch = Number(row.key_epoch);
        if (pinnedFingerprint !== params.fingerprint) {
          const rotateStatement = canonicalTunnelRotateStatement({
            nodeId: params.nodeId,
            keyEpoch: params.keyEpoch,
            newPublicKeyFingerprint: params.fingerprint,
            nonce: params.nonce,
          });
          const validRotation =
            params.keyEpoch > pinnedEpoch &&
            Boolean(params.previousKeySignatureB64) &&
            Boolean(pinnedSpkiB64) &&
            verifyNodeStatement(rotateStatement, params.previousKeySignatureB64!, pinnedSpkiB64);
          if (!validRotation) {
            await tx.rollback().catch(() => undefined);
            this.refusedCount += 1;
            return { ok: false, reason: "node public key mismatch" };
          }
          await tx.execute({
            sql: `UPDATE gateway_remote_tunnel_nodes
                  SET public_key_fingerprint = ?, public_key_spki_b64 = ?, key_epoch = ?, last_seen_at = 0
                  WHERE node_id = ?`,
            args: [
              params.fingerprint,
              params.publicKeySpkiB64,
              params.keyEpoch,
              params.nodeId,
            ],
          });
        } else {
          if (params.keyEpoch < pinnedEpoch) {
            await tx.rollback().catch(() => undefined);
            this.refusedCount += 1;
            return { ok: false, reason: "node key epoch rollback rejected" };
          }
          await tx.execute({
            sql: `UPDATE gateway_remote_tunnel_nodes
                  SET key_epoch = ?, last_seen_at = 0
                  WHERE node_id = ?`,
            args: [params.keyEpoch, params.nodeId],
          });
        }
      }
      await tx.commit();
      committed = true;
      return { ok: true };
    } finally {
      if (!committed) await tx.rollback().catch(() => undefined);
    }
  }

  private handleTunnelFrame(tunnel: ActiveTunnel, frame: TunnelFrame): void {
    if (frame.t === "tunnel.ping") {
      sendTunnelFrame(tunnel.ws, { t: "tunnel.pong", ts: frame.ts });
      return;
    }
    if (frame.t === "tunnel.pong") {
      return;
    }

    if (!("streamId" in frame) || typeof frame.streamId !== "string") {
      return;
    }

    const stream = tunnel.streams.get(frame.streamId);
    if (!stream || stream.ended) return;

    if (stream.kind === "http") {
      this.handleHttpTunnelFrame(tunnel, stream, frame);
      return;
    }
    if (stream.kind === "tcp") {
      this.handleTcpTunnelFrame(tunnel, stream, frame);
      return;
    }

    this.handleWsTunnelFrame(tunnel, stream, frame);
  }

  private onSniConnection(socket: NetSocket): void {
    if (!this.enabled || this.stopped) {
      socket.destroy();
      return;
    }
    // Disable Nagle on the phone <-> relay SNI TCP socket so TLS ClientHello/ServerHello
    // and small interactive Lens WebSocket frames flush immediately.
    socket.setNoDelay(true);
    this.pendingSniSockets.add(socket);

    const chunks: Buffer[] = [];
    let totalBytes = 0;
    let settled = false;

    const peekTimer = setTimeout(() => {
      failPeek();
    }, SNI_PEEK_TIMEOUT_MS);
    peekTimer.unref?.();

    const cleanupPeek = () => {
      clearTimeout(peekTimer);
      this.pendingSniSockets.delete(socket);
      socket.removeListener("data", onPeekData);
      socket.removeListener("error", failPeek);
      socket.removeListener("close", failPeek);
    };

    const failPeek = () => {
      if (settled) return;
      settled = true;
      cleanupPeek();
      if (!socket.destroyed) socket.destroy();
    };

    const onPeekData = (chunk: Buffer) => {
      if (settled || this.stopped) {
        failPeek();
        return;
      }
      chunks.push(chunk);
      totalBytes += chunk.length;
      const combined = chunks.length === 1 ? chunks[0]! : Buffer.concat(chunks);
      const parsed = parseTlsClientHello(combined);
      if (parsed.status === "need_more") {
        if (totalBytes >= MAX_CLIENT_HELLO_BYTES) {
          failPeek();
        }
        return;
      }
      if (parsed.status === "invalid" || !parsed.sni) {
        failPeek();
        return;
      }

      const nodeId = extractTunnelNodeIdFromHost(parsed.sni, this.relayBaseHost);
      if (typeof nodeId !== "string") {
        failPeek();
        return;
      }

      const tunnel = this.tunnels.get(nodeId);
      if (!tunnel || tunnel.closed || tunnel.ws.readyState !== WebSocket.OPEN) {
        failPeek();
        return;
      }
      if (tunnel.streams.size >= MAX_CONCURRENT_STREAMS) {
        failPeek();
        return;
      }

      settled = true;
      cleanupPeek();

      const streamId = randomUUID();
      const remoteIp = socket.remoteAddress ?? "unknown";
      let drainTimer: ReturnType<typeof setInterval> | undefined;
      const pendingChunks: Buffer[] = [];
      let pendingOffset = 0;
      let pendingBytes = 0;
      let pendingFin = false;

      const clearDrainTimer = () => {
        if (drainTimer) {
          clearInterval(drainTimer);
          drainTimer = undefined;
        }
      };

      const sendTcpCloseAndDestroy = (reason: string) => {
        if (stream.ended) return;
        pendingChunks.length = 0;
        pendingOffset = 0;
        pendingBytes = 0;
        pendingFin = false;
        stream.reportClose(reason);
        stream.ended = true;
        stream.cleanupListeners();
        tunnel.streams.delete(streamId);
        if (!tunnel.closed && tunnel.ws.readyState === WebSocket.OPEN) {
          sendTunnelFrame(tunnel.ws, {
            t: "tcp.close",
            streamId,
            reason,
          });
        }
        if (!socket.destroyed) socket.destroy();
      };

      const ensureDrainTimer = () => {
        if (drainTimer) return;
        drainTimer = setInterval(() => {
          if (stream.ended || tunnel.closed) {
            clearDrainTimer();
            return;
          }
          pumpOutbound();
        }, TUNNEL_BACKPRESSURE_POLL_MS);
        drainTimer.unref?.();
      };

      const pumpOutbound = () => {
        if (stream.ended) {
          clearDrainTimer();
          return;
        }
        if (tunnel.closed || tunnel.ws.readyState !== WebSocket.OPEN) {
          sendTcpCloseAndDestroy("tunnel_unavailable");
          return;
        }
        while (pendingChunks.length > 0) {
          const head = pendingChunks[0]!;
          const remaining = head.length - pendingOffset;
          if (remaining <= 0) {
            pendingChunks.shift();
            pendingOffset = 0;
            continue;
          }
          const sliceLen = Math.min(remaining, MAX_TCP_TUNNEL_CHUNK_BYTES);
          // Gate BEFORE enqueuing each slice on the shared tunnel WebSocket so concurrent
          // bulk uploads cannot blow past the interactive headroom before backpressure engages.
          const limit =
            sliceLen <= TUNNEL_INTERACTIVE_CHUNK_BYTES
              ? TUNNEL_WS_INTERACTIVE_HIGH_WATER_BYTES
              : TUNNEL_WS_BULK_HIGH_WATER_BYTES;
          if (tunnel.ws.bufferedAmount >= limit) {
            if (!socket.destroyed && !socket.isPaused()) {
              socket.pause();
            }
            ensureDrainTimer();
            return;
          }
          const slice = head.subarray(pendingOffset, pendingOffset + sliceLen);
          pendingOffset += sliceLen;
          pendingBytes -= sliceLen;
          if (pendingOffset >= head.length) {
            pendingChunks.shift();
            pendingOffset = 0;
          }
          this.totalBytesIn += slice.length;
          sendTunnelFrame(tunnel.ws, {
            t: "tcp.data",
            streamId,
            chunkB64: slice.toString("base64"),
          });
        }
        if (pendingFin) {
          clearDrainTimer();
          sendTcpCloseAndDestroy("client_closed");
          return;
        }
        if (socket.isPaused()) {
          if (tunnel.ws.bufferedAmount <= TUNNEL_WS_BULK_LOW_WATER_BYTES) {
            clearDrainTimer();
            if (!socket.destroyed) socket.resume();
          } else {
            ensureDrainTimer();
          }
        } else {
          clearDrainTimer();
        }
      };

      const onData = (data: Buffer) => {
        if (stream.ended || tunnel.closed || tunnel.ws.readyState !== WebSocket.OPEN) {
          sendTcpCloseAndDestroy("tunnel_unavailable");
          return;
        }
        if (pendingBytes + data.length > MAX_STREAM_BUFFER_BYTES) {
          sendTcpCloseAndDestroy("tcp_outbound_overflow");
          return;
        }
        pendingChunks.push(data);
        pendingBytes += data.length;
        pumpOutbound();
      };

      const onEnd = () => {
        if (stream.ended) return;
        if (pendingChunks.length > 0) {
          pendingFin = true;
          pumpOutbound();
          return;
        }
        sendTcpCloseAndDestroy("client_closed");
      };

      const onClose = (hadError: boolean) => {
        if (stream.ended) return;
        if (!hadError && pendingChunks.length > 0) {
          pendingFin = true;
          pumpOutbound();
          return;
        }
        sendTcpCloseAndDestroy("client_closed");
      };
      const onError = () => {
        sendTcpCloseAndDestroy("client_socket_error");
      };

      const opened = Date.now();
      const stream: PendingTcpStream = {
        written: 0,
        // Blind TLS: the relay knows only its random carrier ID, never the
        // phone, endpoint or request. Suppress short, ordinary HTTP closes.
        reportClose(reason) {
          const ageMs = Date.now() - opened;
          if (ageMs < 5000 && (reason === "client_closed" || reason === "upstream_end")) return;
          try {
            console.info(JSON.stringify({ tag: "tcp-close", hop: "relay", streamId, ageMs, reason }));
          } catch { /* diagnostics only */ }
        },
        kind: "tcp",
        streamId,
        socket,
        ended: false,
        cleanupListeners: () => {
          clearDrainTimer();
          socket.removeListener("data", onData);
          socket.removeListener("end", onEnd);
          socket.removeListener("close", onClose);
          socket.removeListener("error", onError);
        },
      };

      tunnel.streams.set(streamId, stream);
      socket.on("data", onData);
      socket.once("end", onEnd);
      socket.once("close", onClose);
      socket.on("error", onError);

      sendTunnelFrame(tunnel.ws, {
        t: "tcp.open",
        flow: 1,
        streamId,
        sni: parsed.sni,
        remoteIp,
      });

      for (let offset = 0; offset < combined.length; offset += MAX_TCP_TUNNEL_CHUNK_BYTES) {
        const slice = combined.subarray(offset, offset + MAX_TCP_TUNNEL_CHUNK_BYTES);
        sendTunnelFrame(tunnel.ws, {
          t: "tcp.data",
          streamId,
          chunkB64: slice.toString("base64"),
        });
      }
    };

    socket.on("data", onPeekData);
    socket.on("error", failPeek);
    socket.once("close", failPeek);
  }

  private handleTcpTunnelFrame(
    tunnel: ActiveTunnel,
    stream: PendingTcpStream,
    frame: TunnelFrame,
  ): void {
    if (frame.t === "tcp.data") {
      if (stream.socket.destroyed || !stream.socket.writable) return;
      const chunk = Buffer.from(frame.chunkB64, "base64");
      this.totalBytesOut += chunk.length;
      if (stream.socket.writableLength + chunk.length > MAX_STREAM_BUFFER_BYTES) {
        stream.reportClose("tcp_buffer_overflow");
        stream.ended = true;
        stream.cleanupListeners();
        tunnel.streams.delete(stream.streamId);
        sendTunnelFrame(tunnel.ws, {
          t: "tcp.close",
          streamId: stream.streamId,
          reason: "tcp_buffer_overflow",
        });
        stream.socket.destroy();
        return;
      }
      // Never grant credit on enqueue. A write callback covers all earlier
      // chunks in this stream and only this stream. Legacy nodes omit flow.
      const before = stream.written;
      const through = stream.written += chunk.length;
      if (frame.flow === 1 && Math.floor(before / TCP_ACK_INTERVAL) !== Math.floor(through / TCP_ACK_INTERVAL)) {
        stream.socket.write(chunk, error => {
          if (!error && !stream.ended && !tunnel.closed && tunnel.ws.readyState === WebSocket.OPEN) {
            sendTunnelFrame(tunnel.ws, { t: "tcp.ack", streamId: stream.streamId, through });
          }
        });
      } else stream.socket.write(chunk);
      return;
    }

    if (frame.t === "tcp.close") {
      stream.reportClose(frame.reason === "upstream_end" ? "upstream_end" : "node_closed");
      stream.ended = true;
      stream.cleanupListeners();
      endAfterDrain(stream.socket, () => {
        tunnel.streams.delete(stream.streamId);
      });
    }
  }

  private handleHttpTunnelFrame(
    tunnel: ActiveTunnel,
    stream: PendingHttpStream,
    frame: TunnelFrame,
  ): void {
    const { res } = stream;
    if (frame.t === "http.res.start") {
      if (frame.status === 401 || frame.status === 403) this.refusedCount += 1;
      else if (frame.status >= 500) this.failedCount += 1;
      if (stream.headersSent) return;
      stream.headersSent = true;
      res.statusCode = frame.status;
      const setCookies: string[] = [];
      for (const [key, value] of frame.headers) {
        const lower = key.toLowerCase();
        if (isHopByHopHeader(lower)) continue;
        if (lower === "set-cookie") {
          setCookies.push(value);
        } else {
          res.setHeader(key, value);
        }
      }
      if (setCookies.length > 0) {
        res.setHeader("set-cookie", setCookies);
      }
      res.flushHeaders?.();
      if (!frame.hasBody) {
        stream.ended = true;
        stream.cleanupListeners();
        tunnel.streams.delete(stream.streamId);
        res.end();
      }
      return;
    }

    if (frame.t === "http.res.body") {
      const chunk = Buffer.from(frame.chunkB64, "base64");
      this.totalBytesOut += chunk.length;
      stream.bufferedBytes = res.writableLength + chunk.length;
      if (stream.bufferedBytes > MAX_STREAM_BUFFER_BYTES) {
        stream.ended = true;
        stream.cleanupListeners();
        tunnel.streams.delete(stream.streamId);
        sendTunnelFrame(tunnel.ws, {
          t: "http.req.abort",
          streamId: stream.streamId,
          reason: "response_buffer_overflow",
        });
        res.destroy();
        return;
      }
      if (!res.destroyed && !res.writableEnded) {
        res.write(chunk);
      }
      return;
    }

    if (frame.t === "http.res.end") {
      stream.ended = true;
      stream.cleanupListeners();
      tunnel.streams.delete(stream.streamId);
      if (!res.destroyed && !res.writableEnded) {
        res.end();
      }
      return;
    }

    if (frame.t === "http.res.error") {
      if (frame.status === 401 || frame.status === 403) this.refusedCount += 1;
      else this.failedCount += 1;
      stream.ended = true;
      stream.cleanupListeners();
      tunnel.streams.delete(stream.streamId);
      if (!stream.headersSent && !res.headersSent && !res.destroyed) {
        writeJsonResponse(res, frame.status, {
          error: { code: frame.code, message: frame.message },
        });
      } else if (!res.destroyed) {
        res.destroy();
      }
    }
  }

  private handleWsTunnelFrame(
    tunnel: ActiveTunnel,
    stream: PendingWsStream,
    frame: TunnelFrame,
  ): void {
    if (frame.t === "ws.opened") {
      stream.opened = true;
      const queued = stream.earlyFrames.splice(0);
      stream.earlyBufferedBytes = 0;
      for (const item of queued) {
        sendTunnelFrame(tunnel.ws, {
          t: "ws.frame",
          streamId: stream.streamId,
          isBinary: item.isBinary,
          dataB64: item.data.toString("base64"),
        });
      }
      return;
    }

    if (frame.t === "ws.frame") {
      if (stream.ws.readyState !== WebSocket.OPEN) return;
      const data = Buffer.from(frame.dataB64, "base64");
      this.totalBytesOut += data.length;
      if (stream.outbound) {
        stream.outbound.enqueue(data, frame.isBinary);
        return;
      }
      if (stream.ws.bufferedAmount > MAX_STREAM_BUFFER_BYTES) {
        stream.ended = true;
        tunnel.streams.delete(stream.streamId);
        sendTunnelFrame(tunnel.ws, {
          t: "ws.close",
          streamId: stream.streamId,
          code: TUNNEL_CLOSE_OVERFLOW,
          reason: "client buffer overflow",
        });
        void closeWsQuietly(stream.ws, TUNNEL_CLOSE_OVERFLOW, "client buffer overflow");
        return;
      }
      stream.ws.send(data, { binary: frame.isBinary });
      return;
    }

    if (frame.t === "ws.close") {
      stream.ended = true;
      stream.outbound?.clear();
      tunnel.streams.delete(stream.streamId);
      void closeWsQuietly(
        stream.ws,
        sanitizeWsCloseCode(frame.code),
        frame.reason ?? "upstream closed",
      );
    }
  }

  private teardownTunnel(
    tunnel: ActiveTunnel,
    code: number,
    reason: string,
    closers?: Promise<void>[],
  ): void {
    if (tunnel.closed) return;
    tunnel.closed = true;
    if (this.tunnels.get(tunnel.nodeId) === tunnel) {
      this.tunnels.delete(tunnel.nodeId);
    }

    for (const stream of [...tunnel.streams.values()]) {
      stream.ended = true;
      tunnel.streams.delete(stream.streamId);
      if (stream.kind === "http") {
        stream.cleanupListeners();
        if (!stream.headersSent && !stream.res.headersSent && !stream.res.destroyed) {
          writeJsonResponse(stream.res, 503, {
            error: { code: "tunnel_disconnected", message: reason },
          });
        } else if (!stream.res.destroyed) {
          stream.res.destroy();
        }
      } else if (stream.kind === "tcp") {
        stream.reportClose(code === TUNNEL_CLOSE_TIMEOUT ? "tunnel_timeout" : "tunnel_closed");
        stream.cleanupListeners();
        if (!stream.socket.destroyed) {
          stream.socket.destroy();
        }
      } else {
        const c = closeWsQuietly(stream.ws, sanitizeWsCloseCode(code, 1001), reason);
        if (closers) closers.push(c);
      }
    }

    const closeTunnelWs = closeWsQuietly(tunnel.ws, code, reason);
    if (closers) closers.push(closeTunnelWs);
  }

  private ensureSweepTimer(): void {
    if (this.sweepTimer) return;
    const interval = Math.max(100, Math.min(this.heartbeatIntervalMs, this.idleTimeoutMs));
    this.sweepTimer = setInterval(() => {
      if (this.stopped) return;
      const now = this.now();
      for (const tunnel of [...this.tunnels.values()]) {
        if (now - tunnel.lastActivityAt > this.idleTimeoutMs) {
          this.teardownTunnel(tunnel, TUNNEL_CLOSE_TIMEOUT, "tunnel idle timeout");
          continue;
        }
        if (tunnel.ws.readyState === WebSocket.OPEN) {
          sendTunnelFrame(tunnel.ws, { t: "tunnel.ping", ts: now });
        }
      }
    }, interval);
    this.sweepTimer.unref?.();
  }

  private resolveRequestProto(req: IncomingMessage): "http" | "https" {
    if (this.publicUrl?.toLowerCase().startsWith("https:")) return "https";
    const xfProto = req.headers["x-forwarded-proto"];
    const firstProto = (Array.isArray(xfProto) ? xfProto[0] : xfProto)
      ?.split(",", 1)[0]
      ?.trim()
      .toLowerCase();
    if (firstProto === "https") return "https";
    const forwarded = req.headers.forwarded;
    const forwardedStr = Array.isArray(forwarded) ? forwarded[0] : forwarded;
    if (forwardedStr && /(?:^|[;,])\s*proto\s*=\s*"?https"?(?:\s*[;,]|$)/i.test(forwardedStr)) {
      return "https";
    }
    if ((req.socket as { encrypted?: boolean } | undefined)?.encrypted === true) {
      return "https";
    }
    return "http";
  }

  private resolveBaseRelayUrlForUpgrade(upgradeReq: IncomingMessage): string {
    if (this.publicUrl) return this.publicUrl;
    const host = readRequestHost(upgradeReq) ?? "127.0.0.1";
    const proto = this.resolveRequestProto(upgradeReq);
    return `${proto}://${host}`;
  }
}

function parseOptionalSniPort(raw: string | undefined): number | undefined {
  const cleaned = raw?.trim();
  if (!cleaned) return undefined;
  const port = Number(cleaned);
  if (!Number.isInteger(port) || port < 0 || port > 65535) {
    throw new Error(`invalid NEXUS_REMOTE_TUNNEL_SNI_PORT: ${raw}`);
  }
  return port;
}

function resolveRelayBaseHost(
  explicitBaseHost?: string,
  publicUrl?: string,
): string | undefined {
  if (explicitBaseHost?.trim()) {
    return stripPortFromHost(explicitBaseHost);
  }
  if (publicUrl?.trim()) {
    try {
      return new URL(publicUrl.trim()).hostname.toLowerCase();
    } catch {
      return undefined;
    }
  }
  return undefined;
}

function extractBearerToken(authorization: string | undefined): string | null {
  if (!authorization) return null;
  const match = /^Bearer\s+(\S+)$/i.exec(authorization.trim());
  return match?.[1] ?? null;
}

function extractClientIp(req: IncomingMessage): string {
  const xff = req.headers["x-forwarded-for"];
  const firstXff = Array.isArray(xff) ? xff[0] : xff;
  if (typeof firstXff === "string" && firstXff.trim()) {
    return firstXff.split(",", 1)[0]!.trim();
  }
  const realIp = req.headers["x-real-ip"];
  const firstReal = Array.isArray(realIp) ? realIp[0] : realIp;
  if (typeof firstReal === "string" && firstReal.trim()) {
    return firstReal.trim();
  }
  return req.socket?.remoteAddress ?? "unknown";
}

function sendTunnelFrame(ws: WebSocket, frame: TunnelFrame): void {
  if (ws.readyState !== WebSocket.OPEN) return;
  try {
    ws.send(serializeTunnelFrame(frame));
  } catch {
    // Socket error/close handlers clean up.
  }
}

function rawDataToBuffer(data: RawData): Buffer {
  if (Buffer.isBuffer(data)) return data;
  if (typeof data === "string") return Buffer.from(data, "utf8");
  if (Array.isArray(data)) return Buffer.concat(data);
  return Buffer.from(data);
}

function writeJsonResponse(res: ServerResponse, status: number, body: unknown): void {
  if (res.destroyed || res.headersSent) return;
  const payload = JSON.stringify(body);
  res.statusCode = status;
  res.setHeader("cache-control", "private, no-store");
  res.setHeader("content-type", "application/json");
  res.setHeader("content-length", String(Buffer.byteLength(payload, "utf8")));
  res.end(payload);
}

function rejectHttpUpgrade(socket: Duplex, status: number, reason: string): void {
  if (socket.destroyed) return;
  try {
    socket.write(`HTTP/1.1 ${status} ${reason}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n`);
  } catch {
    // Ignore socket write errors on teardown.
  }
  socket.destroy();
}

function closeWsQuietly(ws: WebSocket, code: number, reason: string): Promise<void> {
  if (ws.readyState === WebSocket.CLOSED) return Promise.resolve();
  return new Promise<void>((resolve) => {
    const timer = setTimeout(() => {
      try {
        ws.terminate();
      } catch {
        // Ignore.
      }
      resolve();
    }, 1000);
    timer.unref?.();
    ws.once("close", () => {
      clearTimeout(timer);
      resolve();
    });
    try {
      if (ws.readyState === WebSocket.CONNECTING) {
        ws.terminate();
      } else {
        ws.close(sanitizeWsCloseCode(code), reason.slice(0, 120));
      }
    } catch {
      clearTimeout(timer);
      resolve();
    }
  });
}

export { REMOTE_TUNNEL_WS_PATH };
