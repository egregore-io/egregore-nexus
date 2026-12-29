import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import { Duplex, Readable } from "node:stream";
import { pipeline } from "node:stream/promises";
import * as tls from "node:tls";
import type { Client } from "@libsql/client";
import WebSocket, { type RawData } from "ws";

import { runWithSocketLocality, type SocketLocalityContext } from "../auth/requestIdentity";
import { trackTunnelTrace, noteTunnelClose, type LensTunnelTrace } from "./lensTunnelTrace";
import { TcpWriteWindow } from "./tcpWriteWindow";
import { isOwnerPasskeyCaller, resolveDeviceCallerFromToken } from "../devices/auth";
import { readRemoteAccessPolicy, type RemoteAccessPolicyState } from "../devices/store";
import type { NodeSigningIdentity } from "../peer/nodeIdentity";
import { NodeTlsCertManager } from "./acmeTlsAlpn01";
import { MAX_CLIENT_HELLO_BYTES, parseTlsClientHello } from "./tlsSni";
import {
  buildTunnelPublicUrl,
  canonicalTunnelRegisterStatement,
  classifyTunnelHttpRoute,
  classifyTunnelWsPath,
  extractTunnelDeviceToken,
  hasRawPathTraversal,
  inspectTunnelAuthHeaders,
  isHopByHopHeader,
  isValidTunnelPathAndQuery,
  MAX_CONCURRENT_STREAMS,
  MAX_REQ_BODY_BYTES,
  MAX_STREAM_BUFFER_BYTES,
  MAX_TCP_TUNNEL_CHUNK_BYTES,
  TUNNEL_INTERACTIVE_CHUNK_BYTES,
  TUNNEL_WS_BULK_HIGH_WATER_BYTES,
  TUNNEL_WS_INTERACTIVE_HIGH_WATER_BYTES,
  MAX_TUNNEL_CHUNK_BYTES,
  MAX_TUNNEL_FRAME_BYTES,
  parseTunnelFrame,
  REMOTE_TUNNEL_WS_PATH,
  sanitizeTunneledRequestHeaders,
  sanitizeWsCloseCode,
  serializeTunnelFrame,
  type TunnelFrame,
  type TunnelHeaderPair,
} from "./tunnelProtocol";

export type TunnelConnectionState = "disabled" | "connecting" | "connected" | "error";

export interface TunnelStatusSnapshot {
  state: TunnelConnectionState;
  publicUrl: string | null;
  relayUrl: string | null;
  lastError: string | null;
  connectedAt: string | null;
  relayBlind?: boolean;
}

export type TunneledWsUpgradeHandler = (
  req: IncomingMessage,
  socket: Duplex,
  head: Buffer,
  options?: { publicOrigin?: string; fromTunnel?: boolean },
) => void;

export interface TunnelClientOptions {
  db: () => Promise<Client> | Client;
  nodeSigningIdentity: () => NodeSigningIdentity;
  fetchHandler: (request: Request) => Promise<Response>;
  wsUpgradeHandler?: TunneledWsUpgradeHandler;
  relayToken?: string;
  tlsCertManager?: NodeTlsCertManager;
  acmeDirectoryUrl?: string;
  tlsStorageDir?: string;
  /** @internal Test hook for dialing a local relay port while keeping logical `relayUrl` intact. */
  resolveControlWsUrl?: (relayUrl: string) => string;
  now?: () => number;
  reconnectMinMs?: number;
  reconnectMaxMs?: number;
}

interface ActiveHttpStream {
  kind: "http";
  streamId: string;
  abortController: AbortController;
  bodyController?: ReadableStreamDefaultController<Uint8Array>;
  bodyBytesReceived: number;
  bodyClosed: boolean;
  ended: boolean;
}

interface ActiveWsStream {
  trace?: LensTunnelTrace;
  kind: "ws";
  streamId: string;
  clientWs: WebSocket;
  locality: SocketLocalityContext;
  ended: boolean;
}

interface ActiveTcpStream {
  writer?: TcpWriteWindow;
  trace?: LensTunnelTrace;
  kind: "tcp";
  streamId: string;
  expectedHost: string;
  remoteIp: string;
  peekChunks: Buffer[];
  peekBytes: number;
  handshakeStarted: boolean;
  rawDuplex?: Duplex;
  tlsSocket?: tls.TLSSocket;
  ended: boolean;
}

type ActiveClientStream = ActiveHttpStream | ActiveWsStream | ActiveTcpStream;

function normalizeRelayHost(relayUrl: string | null | undefined): string | null {
  if (typeof relayUrl !== "string" || !relayUrl.trim()) return null;
  try {
    return new URL(relayUrl.trim()).host.toLowerCase();
  } catch {
    return null;
  }
}

function hasConsentedRelayPolicy(
  policy: RemoteAccessPolicyState,
): policy is RemoteAccessPolicyState & { relayUrl: string } {
  const relayHost = normalizeRelayHost(policy.relayUrl);
  return (
    policy.enabled === true &&
    policy.carrierMode === "relay" &&
    relayHost !== null &&
    typeof policy.relayConsentAt === "number" &&
    Number.isFinite(policy.relayConsentAt) &&
    policy.relayConsentAt > 0 &&
    typeof policy.relayConsentHost === "string" &&
    policy.relayConsentHost.trim().toLowerCase() === relayHost
  );
}

export class TunnelClient {
  private readonly getDb: () => Promise<Client> | Client;
  private readonly getSigningIdentity: () => NodeSigningIdentity;
  private readonly fetchHandler: (request: Request) => Promise<Response>;
  private readonly wsUpgradeHandler?: TunneledWsUpgradeHandler;
  private readonly relayToken?: string;
  private readonly tlsCertManager?: NodeTlsCertManager;
  private readonly ownsTlsCertManager: boolean;
  private readonly resolveControlWsUrlFn: (relayUrl: string) => string;
  private readonly now: () => number;
  private readonly reconnectMinMs: number;
  private readonly reconnectMaxMs: number;

  private policy: RemoteAccessPolicyState = {
    enabled: false,
    carrierMode: "none",
    publicUrl: null,
    relayUrl: null,
    relayConsentAt: null,
    relayConsentHost: null,
    chosenAt: null,
    policyRevision: 1,
    updatedAt: 0,
  };
  private started = false;
  private stopped = false;

  private state: TunnelConnectionState = "disabled";
  private registeredPublicUrl: string | null = null;
  private activeRelayUrl: string | null = null;
  private lastError: string | null = null;
  private connectedAt: string | null = null;
  private relayBlindNegotiated = false;

  private ws?: WebSocket;
  private reconnectTimer?: ReturnType<typeof setTimeout>;
  private heartbeatTimer?: ReturnType<typeof setInterval>;
  private reconnectAttempt = 0;
  private generation = 0;
  private readonly streams = new Map<string, ActiveClientStream>();
  private readonly localHttpServer = createServer();
  private readonly localTlsHttpServer = createServer();
  private readonly tlsSocketContexts = new WeakMap<
    object,
    { locality: SocketLocalityContext; publicOrigin: string; expectedHost: string }
  >();

  constructor(options: TunnelClientOptions) {
    this.getDb = options.db;
    this.getSigningIdentity = options.nodeSigningIdentity;
    this.fetchHandler = options.fetchHandler;
    this.wsUpgradeHandler = options.wsUpgradeHandler;
    this.relayToken =
      options.relayToken ??
      (process.env.NEXUS_REMOTE_TUNNEL_TOKEN?.trim() ||
        process.env.NEXUS_PEER_RELAY_TOKEN?.trim() ||
        undefined);
    if (options.tlsCertManager) {
      this.tlsCertManager = options.tlsCertManager;
      this.ownsTlsCertManager = false;
    } else if (options.tlsStorageDir?.trim()) {
      this.tlsCertManager = new NodeTlsCertManager({
        storageDir: options.tlsStorageDir.trim(),
        nodeId: options.nodeSigningIdentity().nodeId,
        directoryUrl: options.acmeDirectoryUrl,
        now: options.now,
      });
      this.ownsTlsCertManager = true;
    } else {
      this.ownsTlsCertManager = false;
    }
    this.resolveControlWsUrlFn = options.resolveControlWsUrl ?? resolveTunnelControlWsUrl;
    this.now = options.now ?? Date.now;
    this.reconnectMinMs = Math.max(25, options.reconnectMinMs ?? 250);
    this.reconnectMaxMs = Math.max(this.reconnectMinMs, options.reconnectMaxMs ?? 15_000);

    this.localTlsHttpServer.on("request", (req, res) => {
      void this.handleLocalTlsHttpRequest(req, res);
    });
    this.localTlsHttpServer.on("upgrade", (req, socket, head) => {
      this.handleLocalTlsUpgrade(req, socket, head);
    });
  }

  getStatus(): TunnelStatusSnapshot {
    let expectedHost: string | null = null;
    if (this.registeredPublicUrl) {
      try {
        expectedHost = new URL(this.registeredPublicUrl).hostname;
      } catch {
        expectedHost = null;
      }
    }
    const relayBlind =
      this.state === "connected" &&
      this.relayBlindNegotiated &&
      Boolean(expectedHost && this.tlsCertManager?.hasValidLeafCert(expectedHost));
    return {
      state: this.state,
      publicUrl: this.registeredPublicUrl,
      relayUrl: this.activeRelayUrl,
      lastError: this.lastError,
      connectedAt: this.connectedAt,
      relayBlind,
    };
  }

  async start(): Promise<void> {
    this.stopped = false;
    this.started = true;
    try {
      const db = await this.getDb();
      const policy = await readRemoteAccessPolicy(db);
      this.syncPolicy(policy);
    } catch (error) {
      this.state = "error";
      this.lastError = error instanceof Error ? error.message : "failed to read remote access policy";
    }
  }

  async stop(): Promise<void> {
    this.stopped = true;
    this.teardownActiveConnection("disabled", null);
    this.localHttpServer.removeAllListeners("upgrade");
    this.localHttpServer.close();
    this.localTlsHttpServer.removeAllListeners("request");
    this.localTlsHttpServer.removeAllListeners("upgrade");
    this.localTlsHttpServer.close();
    if (this.ownsTlsCertManager) {
      this.tlsCertManager?.close();
    }
  }

  syncPolicy(policy: RemoteAccessPolicyState): void {
    const prev = this.policy;
    this.policy = { ...policy };
    if (this.stopped) return;

    const shouldConnect = hasConsentedRelayPolicy(policy);

    if (!shouldConnect) {
      this.teardownActiveConnection("disabled", null);
      return;
    }

    const nextRelayUrl = policy.relayUrl!.trim();
    const relayChanged = prev.relayUrl !== nextRelayUrl || this.activeRelayUrl !== nextRelayUrl;
    if (!this.started) {
      this.activeRelayUrl = nextRelayUrl;
      return;
    }

    if (
      !relayChanged &&
      this.ws &&
      (this.ws.readyState === WebSocket.OPEN || this.ws.readyState === WebSocket.CONNECTING)
    ) {
      return;
    }

    this.teardownActiveConnection("connecting", null);
    this.activeRelayUrl = nextRelayUrl;
    this.reconnectAttempt = 0;
    this.connect(this.generation, nextRelayUrl);
  }

  private teardownActiveConnection(
    nextState: TunnelConnectionState,
    errorMessage: string | null,
  ): void {
    this.generation += 1;
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = undefined;
    }
    if (this.heartbeatTimer) {
      clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = undefined;
    }

    for (const stream of [...this.streams.values()]) {
      this.abortClientStream(stream, "tunnel_teardown");
    }
    this.streams.clear();

    const activeWs = this.ws;
    this.ws = undefined;
    if (activeWs) {
      try {
        if (activeWs.readyState === WebSocket.CONNECTING) {
          activeWs.terminate();
        } else if (
          activeWs.readyState === WebSocket.OPEN ||
          activeWs.readyState === WebSocket.CLOSING
        ) {
          const forceTerminateTimer = setTimeout(() => {
            try {
              if (activeWs.readyState !== WebSocket.CLOSED) {
                activeWs.terminate();
              }
            } catch {
              // Ignore terminate errors.
            }
          }, 1500);
          forceTerminateTimer.unref?.();
          activeWs.once("close", () => clearTimeout(forceTerminateTimer));
          if (activeWs.readyState === WebSocket.OPEN) {
            activeWs.close(1000, "tunnel disabled");
          }
        }
      } catch {
        // Ignore close errors.
      }
    }

    this.state = nextState;
    this.registeredPublicUrl = null;
    this.relayBlindNegotiated = false;
    this.connectedAt = null;
    this.lastError = errorMessage;
    if (nextState === "disabled") {
      this.activeRelayUrl = null;
    }
  }

  private connect(gen: number, relayUrl: string): void {
    if (this.stopped || gen !== this.generation) return;

    let wsUrl: string;
    try {
      wsUrl = this.resolveControlWsUrlFn(relayUrl);
    } catch (error) {
      this.state = "error";
      this.lastError = error instanceof Error ? error.message : "invalid relay URL";
      return;
    }

    this.state = "connecting";
    this.activeRelayUrl = relayUrl;

    const headers: Record<string, string> = {};
    if (this.relayToken) {
      headers.authorization = `Bearer ${this.relayToken}`;
    }

    const ws = new WebSocket(wsUrl, {
      headers,
      maxPayload: MAX_TUNNEL_FRAME_BYTES,
    });
    this.ws = ws;

    ws.once("open", () => {
      // Disable Nagle on the desktop <-> relay tunnel TCP socket so small TLS handshake
      // and interactive Lens frames never incur 40ms delayed-ACK stalls.
      const rawSocket = (ws as WebSocket & { _socket?: { setNoDelay?: (noDelay?: boolean) => void } })._socket;
      rawSocket?.setNoDelay?.(true);
    });

    ws.on("message", (raw) => {
      if (this.stopped || gen !== this.generation || this.ws !== ws) return;
      const frame = parseTunnelFrame(raw);
      if (!frame) return;
      this.handleRelayFrame(ws, gen, relayUrl, frame);
    });

    ws.on("error", (err) => {
      if (this.stopped || gen !== this.generation || this.ws !== ws) return;
      this.lastError = err.message || "tunnel connection error";
    });

    ws.once("close", (code, reasonBuf) => {
      if (this.ws === ws) {
        this.ws = undefined;
      }
      if (this.heartbeatTimer) {
        clearInterval(this.heartbeatTimer);
        this.heartbeatTimer = undefined;
      }
      if (this.stopped || gen !== this.generation) return;

      for (const stream of [...this.streams.values()]) {
        this.abortClientStream(stream, "tunnel_closed");
      }
      this.streams.clear();

      this.registeredPublicUrl = null;
      this.relayBlindNegotiated = false;
      this.connectedAt = null;
      const reason = reasonBuf.toString("utf8");
      this.lastError = reason || `tunnel closed (${code})`;
      this.state = "error";

      if (hasConsentedRelayPolicy(this.policy)) {
        this.scheduleReconnect(gen, this.policy.relayUrl);
      }
    });
  }

  private scheduleReconnect(gen: number, relayUrl: string): void {
    if (this.stopped || gen !== this.generation || this.reconnectTimer) return;
    const delay = Math.min(
      this.reconnectMaxMs,
      this.reconnectMinMs * Math.pow(2, Math.min(this.reconnectAttempt, 10)),
    );
    this.reconnectAttempt += 1;
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = undefined;
      this.connect(gen, relayUrl);
    }, delay);
    this.reconnectTimer.unref?.();
  }

  private handleRelayFrame(
    ws: WebSocket,
    gen: number,
    relayUrl: string,
    frame: TunnelFrame,
  ): void {
    if (frame.t === "tunnel.challenge") {
      const signing = this.getSigningIdentity();
      const statement = canonicalTunnelRegisterStatement({
        nodeId: signing.nodeId,
        keyEpoch: signing.keyEpoch,
        nonce: frame.nonce,
      });
      sendFrame(ws, {
        t: "tunnel.register",
        nodeId: signing.nodeId,
        keyEpoch: signing.keyEpoch,
        publicKeySpkiB64: signing.publicKeySpkiB64,
        signatureB64: signing.signNodeStatement(statement),
      });
      return;
    }

    if (frame.t === "tunnel.registered") {
      const signing = this.getSigningIdentity();
      let validatedPublicUrl: string | null = null;
      try {
        const expectedPublicUrl = buildTunnelPublicUrl(relayUrl, signing.nodeId);
        const expectedParsed = new URL(expectedPublicUrl);
        const claimedNodeId =
          typeof frame.nodeId === "string" ? frame.nodeId.trim().toLowerCase() : "";
        if (
          claimedNodeId === signing.nodeId.toLowerCase() &&
          typeof frame.publicUrl === "string" &&
          frame.publicUrl.trim().length > 0
        ) {
          const claimedParsed = new URL(frame.publicUrl.trim());
          if (
            claimedParsed.origin === expectedParsed.origin &&
            claimedParsed.pathname === "/" &&
            !claimedParsed.search &&
            !claimedParsed.hash &&
            !claimedParsed.username &&
            !claimedParsed.password
          ) {
            validatedPublicUrl = expectedParsed.origin;
          }
        }
      } catch {
        validatedPublicUrl = null;
      }

      if (!validatedPublicUrl) {
        this.state = "error";
        this.registeredPublicUrl = null;
        this.connectedAt = null;
        this.lastError = "relay returned mismatched publicUrl";
        try {
          if (ws.readyState === WebSocket.OPEN) {
            ws.close(1008, "invalid registered publicUrl");
          } else if (ws.readyState === WebSocket.CONNECTING) {
            ws.terminate();
          }
        } catch {
          // Ignore close errors.
        }
        return;
      }

      this.reconnectAttempt = 0;
      this.state = "connected";
      this.registeredPublicUrl = validatedPublicUrl;
      this.relayBlindNegotiated = frame.relayBlind === true;
      this.lastError = null;
      this.connectedAt = new Date(this.now()).toISOString();

      if (this.relayBlindNegotiated && this.tlsCertManager) {
        const expectedHost = new URL(validatedPublicUrl).hostname;
        void this.tlsCertManager.ensureCertificate(expectedHost).catch((error) => {
          if (gen === this.generation && !this.stopped) {
            this.lastError =
              error instanceof Error ? error.message : "failed to provision node TLS certificate";
          }
        });
      }

      if (this.heartbeatTimer) clearInterval(this.heartbeatTimer);
      const interval = Math.max(250, frame.heartbeatIntervalMs || 15_000);
      this.heartbeatTimer = setInterval(() => {
        if (this.stopped || gen !== this.generation || ws.readyState !== WebSocket.OPEN) return;
        sendFrame(ws, { t: "tunnel.ping", ts: this.now() });
      }, interval);
      this.heartbeatTimer.unref?.();
      return;
    }

    if (frame.t === "tunnel.ping") {
      sendFrame(ws, { t: "tunnel.pong", ts: frame.ts });
      return;
    }
    if (frame.t === "tunnel.pong") {
      return;
    }

    const tunnelReady =
      this.state === "connected" &&
      Boolean(this.registeredPublicUrl) &&
      this.policy.enabled === true &&
      this.policy.carrierMode === "relay";
    if (!tunnelReady) {
      if (frame.t === "http.req.start") {
        sendFrame(ws, {
          t: "http.res.error",
          streamId: frame.streamId,
          status: 503,
          code: "tunnel_not_registered",
          message: "tunnel is not registered",
        });
      } else if (frame.t === "ws.open") {
        sendFrame(ws, {
          t: "ws.close",
          streamId: frame.streamId,
          code: 1008,
          reason: "tunnel is not registered",
        });
      } else if (frame.t === "tcp.open") {
        sendFrame(ws, {
          t: "tcp.close",
          streamId: frame.streamId,
          reason: "tunnel is not registered",
        });
      }
      return;
    }

    if (frame.t === "tcp.open") {
      this.handleTcpOpen(ws, gen, frame);
      return;
    }
    if (frame.t === "tcp.ack") {
      const stream = this.streams.get(frame.streamId);
      if (stream?.kind === "tcp" && !stream.ended) stream.writer?.acknowledge(frame.through);
      return;
    }
    if (frame.t === "tcp.data") {
      this.handleTcpData(ws, gen, frame);
      return;
    }
    if (frame.t === "tcp.close") {
      const stream = this.streams.get(frame.streamId);
      if (stream && stream.kind === "tcp") {
        noteTunnelClose(stream.trace, frame.reason);
        this.streams.delete(frame.streamId);
        if (stream.rawDuplex && !stream.rawDuplex.destroyed) {
          stream.ended = true;
          stream.writer?.cancel();
          stream.rawDuplex.push(null);
        } else {
          this.abortClientStream(stream, frame.reason ?? "tcp_closed");
        }
      }
      return;
    }

    if (frame.t === "http.req.start") {
      this.handleHttpStart(ws, gen, frame);
      return;
    }
    if (frame.t === "http.req.body") {
      const stream = this.streams.get(frame.streamId);
      if (!stream || stream.kind !== "http" || stream.ended || stream.bodyClosed) return;
      const chunk = Buffer.from(frame.chunkB64, "base64");
      stream.bodyBytesReceived += chunk.length;
      if (stream.bodyBytesReceived > MAX_REQ_BODY_BYTES) {
        this.abortClientStream(stream, "request_body_too_large");
        sendFrame(ws, {
          t: "http.res.error",
          streamId: frame.streamId,
          status: 413,
          code: "payload_too_large",
          message: "request body exceeds tunnel limit",
        });
        return;
      }
      stream.bodyController?.enqueue(new Uint8Array(chunk));
      return;
    }
    if (frame.t === "http.req.end") {
      const stream = this.streams.get(frame.streamId);
      if (!stream || stream.kind !== "http" || stream.bodyClosed) return;
      stream.bodyClosed = true;
      try {
        stream.bodyController?.close();
      } catch {
        // Already closed.
      }
      return;
    }
    if (frame.t === "http.req.abort") {
      const stream = this.streams.get(frame.streamId);
      if (stream && stream.kind === "http") {
        this.abortClientStream(stream, frame.reason ?? "client_aborted");
      }
      return;
    }

    if (frame.t === "ws.open") {
      this.handleWsOpen(ws, gen, frame);
      return;
    }
    if (frame.t === "ws.frame") {
      const stream = this.streams.get(frame.streamId);
      if (!stream || stream.kind !== "ws" || stream.ended) return;
      if (stream.clientWs.readyState !== WebSocket.OPEN) return;
      if (stream.clientWs.bufferedAmount > MAX_STREAM_BUFFER_BYTES) {
        this.abortClientStream(stream, "stream_buffer_overflow");
        sendFrame(ws, {
          t: "ws.close",
          streamId: frame.streamId,
          code: 4413,
          reason: "stream buffer overflow",
        });
        return;
      }
      const data = Buffer.from(frame.dataB64, "base64");
      runWithSocketLocality(stream.locality, () => {
        stream.clientWs.send(data, { binary: frame.isBinary });
      });
      return;
    }
    if (frame.t === "ws.close") {
      const stream = this.streams.get(frame.streamId);
      if (stream && stream.kind === "ws") {
        noteTunnelClose(stream.trace, "relay_closed");
        stream.ended = true;
        this.streams.delete(frame.streamId);
        try {
          if (stream.clientWs.readyState === WebSocket.CONNECTING) {
            stream.clientWs.terminate();
          } else if (stream.clientWs.readyState === WebSocket.OPEN) {
            stream.clientWs.close(sanitizeWsCloseCode(frame.code), frame.reason ?? "");
          }
        } catch {
          // Ignore close errors.
        }
      }
    }
  }

  private handleHttpStart(
    ws: WebSocket,
    gen: number,
    frame: Extract<TunnelFrame, { t: "http.req.start" }>,
  ): void {
    if (this.relayBlindNegotiated) {
      sendFrame(ws, {
        t: "http.res.error",
        streamId: frame.streamId,
        status: 503,
        code: "relay_blind_required",
        message: "plaintext http tunnel frames are refused when relayBlind is active",
      });
      return;
    }
    if (
      this.state !== "connected" ||
      !this.registeredPublicUrl ||
      !this.policy.enabled ||
      this.policy.carrierMode !== "relay"
    ) {
      sendFrame(ws, {
        t: "http.res.error",
        streamId: frame.streamId,
        status: 503,
        code: "tunnel_not_registered",
        message: "tunnel is not registered",
      });
      return;
    }

    if (!isValidTunnelPathAndQuery(frame.pathAndQuery) || hasRawPathTraversal(frame.pathAndQuery)) {
      sendFrame(ws, {
        t: "http.res.error",
        streamId: frame.streamId,
        status: 403,
        code: "forbidden",
        message: "path traversal or invalid path refused",
      });
      return;
    }
    const baseUrl = this.resolveEffectiveBaseUrl(frame.proto);
    const baseOrigin = new URL(baseUrl).origin;
    let requestUrl: URL;
    try {
      requestUrl = new URL(frame.pathAndQuery, baseUrl);
    } catch {
      sendFrame(ws, {
        t: "http.res.error",
        streamId: frame.streamId,
        status: 400,
        code: "bad_request",
        message: "invalid tunnel request URL",
      });
      return;
    }

    if (requestUrl.origin !== baseOrigin) {
      sendFrame(ws, {
        t: "http.res.error",
        streamId: frame.streamId,
        status: 403,
        code: "forbidden",
        message: "tunneled request origin mismatch",
      });
      return;
    }

    const routeClass = classifyTunnelHttpRoute(frame.method, requestUrl.pathname);
    if (routeClass === "denied") {
      sendFrame(ws, {
        t: "http.res.error",
        streamId: frame.streamId,
        status: 403,
        code: "forbidden",
        message: "route is not reachable over remote tunnel",
      });
      return;
    }

    if (routeClass === "device_auth" || routeClass === "owner_auth") {
      const authCheck = inspectTunnelAuthHeaders(frame.headers);
      if (authCheck.hasDisallowedAuth) {
        sendFrame(ws, {
          t: "http.res.error",
          streamId: frame.streamId,
          status: 403,
          code: "forbidden",
          message: "only owner device credentials are permitted over remote tunnel",
        });
        return;
      }
      if (!authCheck.hasDeviceCred) {
        sendFrame(ws, {
          t: "http.res.error",
          streamId: frame.streamId,
          status: 401,
          code: "unauthorized",
          message: "owner device authentication required over remote tunnel",
        });
        return;
      }
    }

    if (this.streams.size >= MAX_CONCURRENT_STREAMS) {
      sendFrame(ws, {
        t: "http.res.error",
        streamId: frame.streamId,
        status: 503,
        code: "tunnel_overloaded",
        message: "too many concurrent tunnel streams",
      });
      return;
    }

    const abortController = new AbortController();
    const stream: ActiveHttpStream = {
      kind: "http",
      streamId: frame.streamId,
      abortController,
      bodyBytesReceived: 0,
      bodyClosed: !frame.hasBody,
      ended: false,
    };
    this.streams.set(frame.streamId, stream);

    const headers = buildSanitizedHeaders(frame.headers, requestUrl.host);
    const body = frame.hasBody
      ? new ReadableStream<Uint8Array>({
          start: (controller) => {
            stream.bodyController = controller;
          },
          cancel: () => {
            stream.bodyClosed = true;
          },
        })
      : undefined;

    const request = new Request(requestUrl, {
      method: frame.method,
      headers,
      signal: abortController.signal,
      ...(body ? { body, duplex: "half" } : {}),
    } as RequestInit & { duplex?: "half" });

    if (!this.registeredPublicUrl) {
      sendFrame(ws, {
        t: "ws.close",
        streamId: frame.streamId,
        code: 1008,
        reason: "tunnel is not registered",
      });
      return;
    }
    const locality: SocketLocalityContext = {
      remoteAddress: `tunnel:${frame.remoteIp}`,
      forwarded: true,
      tunnelPublicOrigin: new URL(this.registeredPublicUrl).origin,
    };

    void (async () => {
      try {
        if (routeClass === "owner_auth") {
          const ownerAuth = await this.authorizeOwnerTunnelHeaders(frame.headers);
          if (!ownerAuth.ok) {
            if (!stream.ended && !abortController.signal.aborted && gen === this.generation) {
              sendFrame(ws, {
                t: "http.res.error",
                streamId: frame.streamId,
                status: ownerAuth.status,
                code: ownerAuth.code,
                message: ownerAuth.message,
              });
            }
            return;
          }
        }
        const response = await runWithSocketLocality(locality, () => this.fetchHandler(request));
        if (stream.ended || abortController.signal.aborted || gen !== this.generation) {
          await response.body?.cancel?.().catch(() => undefined);
          return;
        }

        const outHeaders: TunnelHeaderPair[] = [];
        const setCookies =
          (response.headers as Headers & { getSetCookie?: () => string[] }).getSetCookie?.() ?? [];
        response.headers.forEach((value, key) => {
          const lower = key.toLowerCase();
          if (lower === "set-cookie" || isHopByHopHeader(lower)) return;
          outHeaders.push([key, value]);
        });
        for (const cookie of setCookies) {
          outHeaders.push(["set-cookie", cookie]);
        }

        sendFrame(ws, {
          t: "http.res.start",
          streamId: frame.streamId,
          status: response.status,
          headers: outHeaders,
          hasBody: Boolean(response.body),
        });

        if (!response.body) {
          stream.ended = true;
          this.streams.delete(frame.streamId);
          return;
        }

        const reader = response.body.getReader();
        const onAbort = () => {
          void reader.cancel().catch(() => undefined);
        };
        if (abortController.signal.aborted) {
          await reader.cancel().catch(() => undefined);
          return;
        }
        abortController.signal.addEventListener("abort", onAbort, { once: true });
        try {
          for (;;) {
            if (abortController.signal.aborted || stream.ended || gen !== this.generation) {
              await reader.cancel().catch(() => undefined);
              break;
            }
            const { value, done } = await reader.read();
            if (done || abortController.signal.aborted || stream.ended || gen !== this.generation) {
              break;
            }
            if (!value || value.byteLength === 0) continue;
            if (ws.bufferedAmount > MAX_STREAM_BUFFER_BYTES) {
              await reader.cancel().catch(() => undefined);
              sendFrame(ws, {
                t: "http.res.error",
                streamId: frame.streamId,
                status: 503,
                code: "tunnel_backpressure",
                message: "tunnel outbound buffer overflow",
              });
              break;
            }
            for (let offset = 0; offset < value.byteLength; offset += MAX_TUNNEL_CHUNK_BYTES) {
              const slice = value.subarray(offset, offset + MAX_TUNNEL_CHUNK_BYTES);
              sendFrame(ws, {
                t: "http.res.body",
                streamId: frame.streamId,
                chunkB64: Buffer.from(slice).toString("base64"),
              });
            }
          }
          if (!abortController.signal.aborted && !stream.ended && gen === this.generation) {
            sendFrame(ws, { t: "http.res.end", streamId: frame.streamId });
          }
        } finally {
          abortController.signal.removeEventListener("abort", onAbort);
          try {
            reader.releaseLock();
          } catch {
            // Ignore.
          }
        }
      } catch (error) {
        if (!abortController.signal.aborted && !stream.ended && gen === this.generation) {
          sendFrame(ws, {
            t: "http.res.error",
            streamId: frame.streamId,
            status: 502,
            code: "tunnel_upstream_error",
            message: error instanceof Error ? error.message : "gateway request failed",
          });
        }
      } finally {
        stream.ended = true;
        this.streams.delete(frame.streamId);
      }
    })();
  }

  private handleWsOpen(
    ws: WebSocket,
    gen: number,
    frame: Extract<TunnelFrame, { t: "ws.open" }>,
  ): void {
    if (this.relayBlindNegotiated) {
      sendFrame(ws, {
        t: "ws.close",
        streamId: frame.streamId,
        code: 1008,
        reason: "relay_blind_required",
      });
      return;
    }
    if (
      this.state !== "connected" ||
      !this.registeredPublicUrl ||
      !this.policy.enabled ||
      this.policy.carrierMode !== "relay"
    ) {
      sendFrame(ws, {
        t: "ws.close",
        streamId: frame.streamId,
        code: 1008,
        reason: "tunnel is not registered",
      });
      return;
    }

    if (!isValidTunnelPathAndQuery(frame.pathAndQuery) || hasRawPathTraversal(frame.pathAndQuery)) {
      sendFrame(ws, {
        t: "ws.close",
        streamId: frame.streamId,
        code: 4403,
        reason: "path traversal or invalid websocket path refused",
      });
      return;
    }

    const baseUrl = this.resolveEffectiveBaseUrl(frame.proto);
    const baseOrigin = new URL(baseUrl).origin;
    let targetUrl: URL;
    try {
      targetUrl = new URL(frame.pathAndQuery, baseUrl);
    } catch {
      sendFrame(ws, {
        t: "ws.close",
        streamId: frame.streamId,
        code: 1008,
        reason: "invalid websocket URL",
      });
      return;
    }

    if (targetUrl.origin !== baseOrigin) {
      sendFrame(ws, {
        t: "ws.close",
        streamId: frame.streamId,
        code: 4403,
        reason: "websocket origin mismatch",
      });
      return;
    }

    const wsClass = classifyTunnelWsPath(targetUrl.pathname);
    if (wsClass === "denied") {
      sendFrame(ws, {
        t: "ws.close",
        streamId: frame.streamId,
        code: 4403,
        reason: "forbidden websocket path",
      });
      return;
    }

    const authCheck = inspectTunnelAuthHeaders(frame.headers);
    if (authCheck.hasDisallowedAuth) {
      sendFrame(ws, {
        t: "ws.close",
        streamId: frame.streamId,
        code: 4403,
        reason: "only owner device credentials are permitted",
      });
      return;
    }
    if (!authCheck.hasDeviceCred) {
      sendFrame(ws, {
        t: "ws.close",
        streamId: frame.streamId,
        code: 4401,
        reason: "owner device authentication required",
      });
      return;
    }

    if (wsClass === "owner_auth") {
      void this.authorizeOwnerTunnelHeaders(frame.headers)
        .then((ownerAuth) => {
          if (gen !== this.generation || this.stopped) return;
          if (!ownerAuth.ok) {
            sendFrame(ws, {
              t: "ws.close",
              streamId: frame.streamId,
              code: ownerAuth.status === 401 ? 4401 : 4403,
              reason: ownerAuth.code,
            });
            return;
          }
          this.openAuthenticatedTunnelWs(ws, gen, frame, targetUrl);
        })
        .catch(() => {
          if (gen !== this.generation || this.stopped) return;
          sendFrame(ws, {
            t: "ws.close",
            streamId: frame.streamId,
            code: 4403,
            reason: "forbidden",
          });
        });
      return;
    }

    this.openAuthenticatedTunnelWs(ws, gen, frame, targetUrl);
  }

  private openAuthenticatedTunnelWs(
    ws: WebSocket,
    gen: number,
    frame: Extract<TunnelFrame, { t: "ws.open" }>,
    targetUrl: URL,
  ): void {

    if (!this.wsUpgradeHandler) {
      sendFrame(ws, {
        t: "ws.close",
        streamId: frame.streamId,
        code: 1011,
        reason: "websocket handler unavailable",
      });
      return;
    }

    if (this.streams.size >= MAX_CONCURRENT_STREAMS) {
      sendFrame(ws, {
        t: "ws.close",
        streamId: frame.streamId,
        code: 4413,
        reason: "too many concurrent tunnel streams",
      });
      return;
    }

    if (!this.registeredPublicUrl) {
      sendFrame(ws, {
        t: "ws.close",
        streamId: frame.streamId,
        code: 1008,
        reason: "tunnel is not registered",
      });
      return;
    }
    const locality: SocketLocalityContext = {
      remoteAddress: `tunnel:${frame.remoteIp}`,
      forwarded: true,
      tunnelPublicOrigin: new URL(this.registeredPublicUrl).origin,
    };

    const trace = trackTunnelTrace(locality, frame.streamId);
    const [clientSide, serverSide] = createInMemoryDuplexPair(locality);
    const upgradeHandler = this.wsUpgradeHandler;

    const onRequest = (req: IncomingMessage, res: { end: (s?: string) => void; statusCode: number }) => {
      if (req.socket !== serverSide) return;
      res.statusCode = 404;
      res.end();
    };
    const onUpgrade = (req: IncomingMessage, socket: Duplex, head: Buffer) => {
      if (socket !== serverSide) return;
      cleanupServerListeners();
      runWithSocketLocality(locality, () => {
        upgradeHandler(req, socket, head, { publicOrigin: targetUrl.origin });
      });
    };
    const cleanupServerListeners = () => {
      this.localHttpServer.removeListener("request", onRequest);
      this.localHttpServer.removeListener("upgrade", onUpgrade);
    };
    serverSide.once("close", cleanupServerListeners);
    this.localHttpServer.on("request", onRequest);
    this.localHttpServer.on("upgrade", onUpgrade);
    this.localHttpServer.emit("connection", serverSide);

    const sanitizedPairs = sanitizeTunneledRequestHeaders(frame.headers, { isWebSocket: true });
    const headerRecord: Record<string, string | string[]> = {};
    for (const [k, v] of sanitizedPairs) {
      if (k === "host") continue;
      const existing = headerRecord[k];
      if (existing === undefined) {
        headerRecord[k] = v;
      } else if (Array.isArray(existing)) {
        existing.push(v);
      } else {
        headerRecord[k] = [existing, v];
      }
    }
    headerRecord.host = targetUrl.host;

    const localWsUrl = `ws://${targetUrl.host}${targetUrl.pathname}${targetUrl.search}`;
    const clientWs = new WebSocket(localWsUrl, frame.protocols, {
      createConnection: () => clientSide as unknown as import("node:net").Socket,
      headers: headerRecord,
      maxPayload: MAX_TUNNEL_FRAME_BYTES,
      perMessageDeflate: false,
    });

    const stream: ActiveWsStream = {
      trace,
      kind: "ws",
      streamId: frame.streamId,
      clientWs,
      locality,
      ended: false,
    };
    this.streams.set(frame.streamId, stream);

    let opened = false;
    clientWs.once("open", () => {
      if (stream.ended || gen !== this.generation) {
        try {
          clientWs.close(1001, "tunnel closed");
        } catch {
          // Ignore.
        }
        return;
      }
      opened = true;
      sendFrame(ws, {
        t: "ws.opened",
        streamId: frame.streamId,
        ...(clientWs.protocol ? { protocol: clientWs.protocol } : {}),
      });
    });

    clientWs.on("message", (data, isBinary) => {
      if (stream.ended || gen !== this.generation || ws.readyState !== WebSocket.OPEN) return;
      const buf = rawDataToBuffer(data);
      sendFrame(ws, {
        t: "ws.frame",
        streamId: frame.streamId,
        isBinary,
        dataB64: buf.toString("base64"),
      });
    });

    clientWs.once("unexpected-response", (_req, res) => {
      if (stream.ended) return;
      stream.ended = true;
      this.streams.delete(frame.streamId);
      const code = res.statusCode === 401 ? 4401 : res.statusCode === 403 ? 4403 : 1008;
      res.resume();
      sendFrame(ws, {
        t: "ws.close",
        streamId: frame.streamId,
        code,
        reason: `HTTP ${res.statusCode ?? 403}`,
      });
    });

    clientWs.on("error", () => {
      if (stream.ended) return;
      stream.ended = true;
      this.streams.delete(frame.streamId);
      if (gen === this.generation && ws.readyState === WebSocket.OPEN) {
        sendFrame(ws, {
          t: "ws.close",
          streamId: frame.streamId,
          code: opened ? 1011 : 1008,
          reason: "local websocket error",
        });
      }
    });

    clientWs.once("close", (code, reasonBuf) => {
      if (stream.ended) return;
      stream.ended = true;
      this.streams.delete(frame.streamId);
      if (gen === this.generation && ws.readyState === WebSocket.OPEN) {
        sendFrame(ws, {
          t: "ws.close",
          streamId: frame.streamId,
          code: sanitizeWsCloseCode(code),
          reason: reasonBuf.toString("utf8") || undefined,
        });
      }
    });
  }

  private handleTcpOpen(
    ws: WebSocket,
    _gen: number,
    frame: Extract<TunnelFrame, { t: "tcp.open" }>,
  ): void {
    if (
      this.state !== "connected" ||
      !this.relayBlindNegotiated ||
      !this.registeredPublicUrl ||
      !this.policy.enabled ||
      this.policy.carrierMode !== "relay"
    ) {
      sendFrame(ws, {
        t: "tcp.close",
        streamId: frame.streamId,
        reason: "tunnel_not_registered",
      });
      return;
    }

    const expectedHost = new URL(this.registeredPublicUrl).hostname.toLowerCase();
    const sni = typeof frame.sni === "string" ? frame.sni.trim().toLowerCase() : "";
    if (!sni || sni !== expectedHost) {
      sendFrame(ws, {
        t: "tcp.close",
        streamId: frame.streamId,
        reason: "sni_mismatch",
      });
      return;
    }

    if (this.streams.size >= MAX_CONCURRENT_STREAMS) {
      sendFrame(ws, {
        t: "tcp.close",
        streamId: frame.streamId,
        reason: "too_many_streams",
      });
      return;
    }

    const stream: ActiveTcpStream = {
      kind: "tcp",
      streamId: frame.streamId,
      expectedHost,
      remoteIp: frame.remoteIp,
      peekChunks: [],
      peekBytes: 0,
      handshakeStarted: false,
      ended: false,
    };
    if (frame.flow === 1) {
      stream.writer = new TcpWriteWindow(
        chunk => sendFrame(ws, { t: "tcp.data", streamId: stream.streamId, flow: 1,
          chunkB64: chunk.toString("base64") }),
        (nextChunkBytes = 0) => {
          if (ws.readyState !== WebSocket.OPEN) return false;
          const limit =
            nextChunkBytes > 0 && nextChunkBytes <= TUNNEL_INTERACTIVE_CHUNK_BYTES
              ? TUNNEL_WS_INTERACTIVE_HIGH_WATER_BYTES
              : TUNNEL_WS_BULK_HIGH_WATER_BYTES;
          return ws.bufferedAmount < limit;
        },
        () => this.closeTcpStream(ws, stream, "tcp_write_stalled"),
      );
    }
    this.streams.set(frame.streamId, stream);
  }

  private handleTcpData(
    ws: WebSocket,
    gen: number,
    frame: Extract<TunnelFrame, { t: "tcp.data" }>,
  ): void {
    const stream = this.streams.get(frame.streamId);
    if (!stream || stream.kind !== "tcp" || stream.ended) return;

    const chunk = Buffer.from(frame.chunkB64, "base64");
    if (!stream.handshakeStarted) {
      stream.peekChunks.push(chunk);
      stream.peekBytes += chunk.length;
      if (stream.peekBytes > MAX_CLIENT_HELLO_BYTES) {
        this.closeTcpStream(ws, stream, "client_hello_too_large");
        return;
      }

      const combined =
        stream.peekChunks.length === 1 ? stream.peekChunks[0]! : Buffer.concat(stream.peekChunks);
      const parsed = parseTlsClientHello(combined);
      if (parsed.status === "need_more") {
        return;
      }
      if (parsed.status === "invalid") {
        this.closeTcpStream(ws, stream, parsed.reason);
        return;
      }
      if (!parsed.sni || parsed.sni.toLowerCase() !== stream.expectedHost) {
        this.closeTcpStream(ws, stream, "sni_mismatch");
        return;
      }

      stream.handshakeStarted = true;
      stream.peekChunks.length = 0;

      const isAcmeAlpn = parsed.alpnProtocols.includes("acme-tls/1");
      if (isAcmeAlpn) {
        const challengeCtx = this.tlsCertManager?.getAlpnChallengeContext(stream.expectedHost);
        if (!challengeCtx) {
          this.closeTcpStream(ws, stream, "no_active_acme_challenge");
          return;
        }
        const rawDuplex = this.createTcpTunnelDuplex(ws, gen, stream);
        stream.rawDuplex = rawDuplex;
        rawDuplex.push(combined);

        const tlsSocket = new tls.TLSSocket(rawDuplex, {
          isServer: true,
          secureContext: challengeCtx,
          ALPNProtocols: ["acme-tls/1"],
        });
        stream.tlsSocket = tlsSocket;
        tlsSocket.once("secure", () => {
          if (!tlsSocket.destroyed) {
            tlsSocket.end();
          }
        });
        tlsSocket.on("error", () => {
          this.closeTcpStream(ws, stream, "acme_tls_error");
        });
        tlsSocket.once("close", () => {
          this.closeTcpStream(ws, stream, "acme_tls_closed");
        });
        return;
      }

      const leafCtx = this.tlsCertManager?.getLeafSecureContext(stream.expectedHost);
      if (!leafCtx) {
        this.closeTcpStream(ws, stream, "no_leaf_tls_cert");
        return;
      }

      const rawDuplex = this.createTcpTunnelDuplex(ws, gen, stream);
      stream.rawDuplex = rawDuplex;
      rawDuplex.push(combined);

      const tlsSocket = new tls.TLSSocket(rawDuplex, {
        isServer: true,
        secureContext: leafCtx,
        ALPNProtocols: ["http/1.1"],
      });
      stream.tlsSocket = tlsSocket;

      const publicOrigin = new URL(this.registeredPublicUrl!).origin;
      const locality: SocketLocalityContext = {
        remoteAddress: `tunnel:${stream.remoteIp}`,
        forwarded: true,
        tunnelPublicOrigin: publicOrigin,
      };
      stream.trace = trackTunnelTrace(locality, stream.streamId);
      this.tlsSocketContexts.set(tlsSocket, {
        locality,
        publicOrigin,
        expectedHost: stream.expectedHost,
      });

      tlsSocket.on("error", () => {
        this.closeTcpStream(ws, stream, "tls_socket_error");
      });
      tlsSocket.once("close", () => {
        this.closeTcpStream(ws, stream, "tls_socket_closed");
      });

      this.localTlsHttpServer.emit("connection", tlsSocket);
      return;
    }

    if (!stream.rawDuplex || stream.rawDuplex.destroyed) return;
    if (stream.rawDuplex.readableLength + chunk.length > MAX_STREAM_BUFFER_BYTES) {
      this.closeTcpStream(ws, stream, "stream_buffer_overflow");
      return;
    }
    stream.rawDuplex.push(chunk);
  }

  private createTcpTunnelDuplex(ws: WebSocket, gen: number, stream: ActiveTcpStream): Duplex {
    const duplex = new Duplex({
      read() {},
      write: (chunk: Buffer | string, _enc, cb) => {
        if (stream.ended || gen !== this.generation || ws.readyState !== WebSocket.OPEN) {
          cb();
          return;
        }
        const buf = typeof chunk === "string" ? Buffer.from(chunk) : chunk;
        if (stream.writer) return stream.writer.write(buf, cb);
        if (ws.bufferedAmount > MAX_STREAM_BUFFER_BYTES) {
          this.closeTcpStream(ws, stream, "stream_buffer_overflow");
          cb(new Error("stream buffer overflow"));
          return;
        }
        for (let offset = 0; offset < buf.length; offset += MAX_TCP_TUNNEL_CHUNK_BYTES) {
          const slice = buf.subarray(offset, offset + MAX_TCP_TUNNEL_CHUNK_BYTES);
          sendFrame(ws, {
            t: "tcp.data",
            streamId: stream.streamId,
            chunkB64: slice.toString("base64"),
          });
        }
        cb();
      },
      final: (cb) => {
        if (!stream.ended && gen === this.generation && ws.readyState === WebSocket.OPEN) {
          noteTunnelClose(stream.trace, "upstream_end");
          sendFrame(ws, {
            t: "tcp.close",
            streamId: stream.streamId,
            reason: "upstream_end",
          });
        }
        stream.ended = true;
        this.streams.delete(stream.streamId);
        cb();
      },
    });
    patchInMemorySocket(duplex);
    return duplex;
  }

  private closeTcpStream(ws: WebSocket, stream: ActiveTcpStream, reason: string): void {
    if (stream.ended) return;
    noteTunnelClose(stream.trace, reason);
    stream.ended = true;
    stream.writer?.cancel();
    this.streams.delete(stream.streamId);
    if (ws.readyState === WebSocket.OPEN) {
      sendFrame(ws, {
        t: "tcp.close",
        streamId: stream.streamId,
        reason,
      });
    }
    if (stream.tlsSocket && !stream.tlsSocket.destroyed) {
      stream.tlsSocket.destroy();
    }
    if (stream.rawDuplex && !stream.rawDuplex.destroyed) {
      stream.rawDuplex.destroy();
    }
  }

  private async handleLocalTlsHttpRequest(
    req: IncomingMessage,
    res: ServerResponse,
  ): Promise<void> {
    const ctx = this.tlsSocketContexts.get(req.socket);
    if (!ctx) {
      res.statusCode = 500;
      res.end();
      return;
    }

    const sendJsonError = (
      status: number,
      code: string,
      message: string,
      closeConnection = false,
    ) => {
      if (res.destroyed || res.headersSent) return;
      res.statusCode = status;
      res.setHeader("cache-control", "private, no-store");
      res.setHeader("content-type", "application/json");
      if (closeConnection) {
        req.pause();
        res.setHeader("connection", "close");
        res.end(JSON.stringify({ error: { code, message } }), () => {
          if (!req.destroyed) req.destroy();
        });
        return;
      }
      res.end(JSON.stringify({ error: { code, message } }));
    };

    const rawUrl = req.url ?? "/";
    if (!isValidTunnelPathAndQuery(rawUrl) || hasRawPathTraversal(rawUrl)) {
      sendJsonError(403, "forbidden", "path traversal or invalid path refused");
      return;
    }

    const expectedOrigin = new URL(ctx.publicOrigin).origin;
    let requestUrl: URL;
    try {
      requestUrl = new URL(rawUrl, expectedOrigin);
    } catch {
      sendJsonError(400, "bad_request", "invalid request URL");
      return;
    }

    if (requestUrl.origin !== expectedOrigin) {
      sendJsonError(403, "forbidden", "tunneled request origin mismatch");
      return;
    }

    const method = (req.method ?? "GET").toUpperCase();
    const routeClass = classifyTunnelHttpRoute(method, requestUrl.pathname);
    if (routeClass === "denied") {
      sendJsonError(403, "forbidden", "route is not reachable over remote tunnel");
      return;
    }

    if (routeClass === "device_auth" || routeClass === "owner_auth") {
      const authCheck = inspectTunnelAuthHeaders(
        req.headers as Record<string, string | string[] | undefined>,
      );
      if (authCheck.hasDisallowedAuth) {
        sendJsonError(
          403,
          "forbidden",
          "only owner device credentials are permitted over remote tunnel",
        );
        return;
      }
      if (!authCheck.hasDeviceCred) {
        sendJsonError(
          401,
          "unauthorized",
          "owner device authentication required over remote tunnel",
        );
        return;
      }
      if (routeClass === "owner_auth") {
        const ownerAuth = await this.authorizeOwnerTunnelHeaders(
          req.headers as Record<string, string | string[] | undefined>,
        );
        if (!ownerAuth.ok) {
          sendJsonError(ownerAuth.status, ownerAuth.code, ownerAuth.message);
          return;
        }
      }
    }

    const rawContentLength = req.headers["content-length"];
    const contentLengthStr = Array.isArray(rawContentLength)
      ? rawContentLength[0]
      : rawContentLength;
    if (contentLengthStr !== undefined) {
      const parsedLength = Number(contentLengthStr.trim());
      if (Number.isFinite(parsedLength) && parsedLength > MAX_REQ_BODY_BYTES) {
        sendJsonError(
          413,
          "payload_too_large",
          "request body exceeds maximum allowed size",
          true,
        );
        return;
      }
    }

    const abortController = new AbortController();
    const onAborted = () => abortController.abort("client_aborted");
    const onClose = () => {
      if (!res.writableFinished) abortController.abort("client_disconnected");
    };
    req.once("aborted", onAborted);
    res.once("close", onClose);

    try {
      const hasBody = method !== "GET" && method !== "HEAD";
      const bodyResult = hasBody
        ? await readLimitedIncomingBody(req, MAX_REQ_BODY_BYTES, abortController.signal)
        : ({ ok: true, body: undefined } as const);
      if (!bodyResult.ok) {
        if (bodyResult.reason === "too_large") {
          sendJsonError(
            413,
            "payload_too_large",
            "request body exceeds maximum allowed size",
            true,
          );
        } else if (!res.destroyed) {
          res.destroy();
        }
        return;
      }

      if (abortController.signal.aborted || res.destroyed) {
        return;
      }

      const headers = buildSanitizedHeaders(
        req.headers as Record<string, string | string[] | undefined>,
        requestUrl.host,
      );
      const request = new Request(requestUrl, {
        method,
        headers,
        signal: abortController.signal,
        ...(bodyResult.body !== undefined ? { body: new Uint8Array(bodyResult.body) } : {}),
      });

      const response = await runWithSocketLocality(ctx.locality, () =>
        this.fetchHandler(request),
      );
      await writeTunnelFetchResponse(res, response, abortController.signal);
    } catch (error) {
      if (isTunnelClientDisconnectError(error, req, res, abortController.signal)) {
        return;
      }
      if (!isTunnelResponseClosed(res) && !res.headersSent) {
        sendJsonError(
          502,
          "tunnel_upstream_error",
          error instanceof Error ? error.message : "gateway request failed",
        );
      } else if (!res.destroyed) {
        res.destroy();
      }
    } finally {
      req.removeListener("aborted", onAborted);
      res.removeListener("close", onClose);
    }
  }

  private async handleLocalTlsUpgrade(
    req: IncomingMessage,
    socket: Duplex,
    head: Buffer,
  ): Promise<void> {
    const ctx = this.tlsSocketContexts.get(socket);
    if (!ctx || !this.wsUpgradeHandler) {
      socket.destroy();
      return;
    }

    const rejectUpgrade = (status: 401 | 403) => {
      if (socket.destroyed) return;
      const statusText = status === 401 ? "Unauthorized" : "Forbidden";
      socket.write(
        `HTTP/1.1 ${status} ${statusText}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n`,
        () => {
          if (!socket.destroyed) socket.destroy();
        },
      );
    };

    const rawUrl = req.url ?? "/";
    if (!isValidTunnelPathAndQuery(rawUrl) || hasRawPathTraversal(rawUrl)) {
      rejectUpgrade(403);
      return;
    }

    const expectedOrigin = new URL(ctx.publicOrigin).origin;
    let targetUrl: URL;
    try {
      targetUrl = new URL(rawUrl, expectedOrigin);
    } catch {
      rejectUpgrade(403);
      return;
    }

    if (targetUrl.origin !== expectedOrigin) {
      rejectUpgrade(403);
      return;
    }

    const wsClass = classifyTunnelWsPath(targetUrl.pathname);
    if (wsClass === "denied") {
      rejectUpgrade(403);
      return;
    }

    const authCheck = inspectTunnelAuthHeaders(
      req.headers as Record<string, string | string[] | undefined>,
    );
    if (authCheck.hasDisallowedAuth) {
      rejectUpgrade(403);
      return;
    }
    if (!authCheck.hasDeviceCred) {
      rejectUpgrade(401);
      return;
    }
    if (wsClass === "owner_auth") {
      const ownerAuth = await this.authorizeOwnerTunnelHeaders(
        req.headers as Record<string, string | string[] | undefined>,
      );
      if (!ownerAuth.ok) {
        rejectUpgrade(ownerAuth.status);
        return;
      }
    }

    const sanitizedPairs = sanitizeTunneledRequestHeaders(
      req.headers as Record<string, string | string[] | undefined>,
      { isWebSocket: true },
    );
    const headerRecord: Record<string, string | string[]> = {};
    for (const [k, v] of sanitizedPairs) {
      if (k === "host") continue;
      const existing = headerRecord[k];
      if (existing === undefined) {
        headerRecord[k] = v;
      } else if (Array.isArray(existing)) {
        existing.push(v);
      } else {
        headerRecord[k] = [existing, v];
      }
    }
    headerRecord.host = targetUrl.host;
    // Preserve only RFC 6455 handshake headers parsed on the TLS upgrade socket for wsUpgradeHandler.
    for (const wsHdr of [
      "upgrade",
      "connection",
      "sec-websocket-key",
      "sec-websocket-version",
      "sec-websocket-extensions",
      "sec-websocket-protocol",
    ] as const) {
      const val = req.headers[wsHdr];
      if (val !== undefined) {
        headerRecord[wsHdr] = val;
      }
    }

    const sanitizedReq = new Proxy(req, {
      get(target, prop) {
        if (prop === "headers") return headerRecord;
        const value = Reflect.get(target, prop, target);
        return typeof value === "function" ? value.bind(target) : value;
      },
    });

    runWithSocketLocality(ctx.locality, () => {
      this.wsUpgradeHandler!(sanitizedReq, socket, head, {
        publicOrigin: expectedOrigin,
        fromTunnel: true,
      });
    });
  }

  private abortClientStream(stream: ActiveClientStream, reason: string): void {
    if (stream.ended) return;
    if (stream.kind !== "http") noteTunnelClose(stream.trace, reason === "stream_buffer_overflow" ? reason : "tunnel_closed");
    stream.ended = true;
    if (stream.kind === "tcp") {
      stream.writer?.cancel();
      if (stream.tlsSocket && !stream.tlsSocket.destroyed) {
        stream.tlsSocket.destroy();
      }
      if (stream.rawDuplex && !stream.rawDuplex.destroyed) {
        stream.rawDuplex.destroy();
      }
      return;
    }
    if (stream.kind === "http") {
      if (!stream.bodyClosed) {
        stream.bodyClosed = true;
        try {
          stream.bodyController?.error(new Error(reason));
        } catch {
          // Ignore.
        }
      }
      stream.abortController.abort(reason);
      return;
    }
    try {
      if (stream.clientWs.readyState === WebSocket.CONNECTING) {
        stream.clientWs.terminate();
      } else if (stream.clientWs.readyState === WebSocket.OPEN) {
        stream.clientWs.close(1001, reason.slice(0, 120));
      }
    } catch {
      // Ignore.
    }
  }

  private async authorizeOwnerTunnelHeaders(
    headers:
      | ReadonlyArray<TunnelHeaderPair>
      | Headers
      | Record<string, string | string[] | undefined>,
  ): Promise<
    { ok: true } | { ok: false; status: 401 | 403; code: string; message: string }
  > {
    const authCheck = inspectTunnelAuthHeaders(headers);
    if (authCheck.hasDisallowedAuth) {
      return {
        ok: false,
        status: 403,
        code: "forbidden",
        message: "only owner device credentials are permitted over remote tunnel",
      };
    }
    const token = extractTunnelDeviceToken(headers);
    if (!token) {
      return {
        ok: false,
        status: 401,
        code: "unauthorized",
        message: "owner passkey authentication required over remote tunnel",
      };
    }
    try {
      const db = await Promise.resolve(this.getDb());
      const resolved = await resolveDeviceCallerFromToken(db, token, { now: this.now() });
      if (resolved.kind === "disabled") {
        return {
          ok: false,
          status: 403,
          code: "remote_access_disabled",
          message: "remote access is disabled on this node",
        };
      }
      if (resolved.kind !== "caller") {
        return {
          ok: false,
          status: 401,
          code: "unauthorized",
          message: "invalid or revoked owner passkey session",
        };
      }
      if (!isOwnerPasskeyCaller(resolved.caller)) {
        return {
          ok: false,
          status: 403,
          code: "forbidden",
          message: "owner passkey role required for this route over remote tunnel",
        };
      }
      return { ok: true };
    } catch {
      return {
        ok: false,
        status: 401,
        code: "unauthorized",
        message: "owner passkey session verification failed",
      };
    }
  }

  private resolveEffectiveBaseUrl(proto: "http" | "https"): string {
    const base =
      this.registeredPublicUrl ??
      this.policy.publicUrl ??
      (this.policy.relayUrl
        ? buildTunnelPublicUrl(this.policy.relayUrl, this.getSigningIdentity().nodeId)
        : "https://localhost");
    const parsed = new URL(base);
    if (proto === "https") {
      parsed.protocol = "https:";
    }
    return parsed.origin;
  }
}

export function resolveTunnelControlWsUrl(relayUrl: string): string {
  const parsed = new URL(relayUrl.trim());
  if (parsed.protocol === "http:") parsed.protocol = "ws:";
  else if (parsed.protocol === "https:") parsed.protocol = "wss:";
  else if (parsed.protocol !== "ws:" && parsed.protocol !== "wss:") {
    throw new Error(`unsupported relay URL protocol: ${parsed.protocol}`);
  }
  parsed.pathname = REMOTE_TUNNEL_WS_PATH;
  parsed.search = "";
  parsed.hash = "";
  return parsed.toString();
}

function readLimitedIncomingBody(
  req: IncomingMessage,
  maxBytes: number,
  signal: AbortSignal,
): Promise<{ ok: true; body: Buffer } | { ok: false; reason: "too_large" | "aborted" | "error" }> {
  if (signal.aborted || req.destroyed) {
    return Promise.resolve({ ok: false, reason: "aborted" });
  }
  if (req.readableEnded) {
    return Promise.resolve({ ok: true, body: Buffer.alloc(0) });
  }
  return new Promise((resolve) => {
    const chunks: Buffer[] = [];
    let totalBytes = 0;
    let settled = false;

    const cleanup = () => {
      req.removeListener("data", onData);
      req.removeListener("end", onEnd);
      req.removeListener("aborted", onAborted);
      req.removeListener("close", onClose);
      req.removeListener("error", onError);
      signal.removeEventListener("abort", onAborted);
    };

    const finish = (
      result: { ok: true; body: Buffer } | { ok: false; reason: "too_large" | "aborted" | "error" },
    ) => {
      if (settled) return;
      settled = true;
      cleanup();
      resolve(result);
    };

    const onData = (chunk: Buffer | string) => {
      const buf = typeof chunk === "string" ? Buffer.from(chunk) : chunk;
      totalBytes += buf.length;
      if (totalBytes > maxBytes) {
        req.pause();
        finish({ ok: false, reason: "too_large" });
        return;
      }
      chunks.push(buf);
    };

    const onEnd = () => {
      finish({ ok: true, body: chunks.length === 0 ? Buffer.alloc(0) : Buffer.concat(chunks) });
    };

    const onAborted = () => {
      finish({ ok: false, reason: "aborted" });
    };

    const onClose = () => {
      if (!req.complete) {
        finish({ ok: false, reason: "aborted" });
      }
    };

    const onError = () => {
      finish({ ok: false, reason: "error" });
    };

    req.on("data", onData);
    req.once("end", onEnd);
    req.once("aborted", onAborted);
    req.once("close", onClose);
    req.once("error", onError);
    signal.addEventListener("abort", onAborted, { once: true });
  });
}

function buildSanitizedHeaders(
  pairs: ReadonlyArray<TunnelHeaderPair> | Headers | Record<string, string | string[] | undefined>,
  host: string,
): Headers {
  const headers = new Headers();
  const cleanPairs = sanitizeTunneledRequestHeaders(pairs);
  for (const [k, v] of cleanPairs) {
    if (k === "host") continue;
    headers.append(k, v);
  }
  headers.set("host", host);
  return headers;
}

function patchInMemorySocket(sock: Duplex): void {
  const s = sock as Duplex & {
    setNoDelay?: () => Duplex;
    setTimeout?: () => Duplex;
    setKeepAlive?: () => Duplex;
    destroySoon?: () => void;
    ref?: () => Duplex;
    unref?: () => Duplex;
  };
  s.setNoDelay = () => sock;
  s.setTimeout = () => sock;
  s.setKeepAlive = () => sock;
  s.destroySoon = () => sock.destroy();
  s.ref = () => sock;
  s.unref = () => sock;
}

function createInMemoryDuplexPair(locality: SocketLocalityContext): [Duplex, Duplex] {
  let aClosed = false;
  let bClosed = false;

  const clientSide = new Duplex({
    read() {},
    write(chunk, _enc, cb) {
      if (!bClosed) {
        runWithSocketLocality(locality, () => {
          serverSide.push(chunk);
        });
      }
      cb();
    },
    final(cb) {
      bClosed = true;
      runWithSocketLocality(locality, () => {
        serverSide.push(null);
      });
      cb();
    },
  });

  const serverSide = new Duplex({
    read() {},
    write(chunk, _enc, cb) {
      if (!aClosed) clientSide.push(chunk);
      cb();
    },
    final(cb) {
      aClosed = true;
      clientSide.push(null);
      cb();
    },
  });

  const patchSocket = (sock: Duplex) => {
    const s = sock as Duplex & {
      setNoDelay?: () => Duplex;
      setTimeout?: () => Duplex;
      setKeepAlive?: () => Duplex;
      destroySoon?: () => void;
    };
    s.setNoDelay = () => sock;
    s.setTimeout = () => sock;
    s.setKeepAlive = () => sock;
    s.destroySoon = () => sock.destroy();
  };
  patchSocket(clientSide);
  patchSocket(serverSide);

  clientSide.once("close", () => {
    aClosed = true;
    if (!serverSide.destroyed) serverSide.destroy();
  });
  serverSide.once("close", () => {
    bClosed = true;
    if (!clientSide.destroyed) clientSide.destroy();
  });

  return [clientSide, serverSide];
}

function rawDataToBuffer(data: RawData): Buffer {
  if (Buffer.isBuffer(data)) return data;
  if (typeof data === "string") return Buffer.from(data, "utf8");
  if (Array.isArray(data)) return Buffer.concat(data);
  return Buffer.from(data);
}

function sendFrame(ws: WebSocket, frame: TunnelFrame): void {
  if (ws.readyState !== WebSocket.OPEN) return;
  try {
    ws.send(serializeTunnelFrame(frame));
  } catch {
    // Socket error/close handlers clean up.
  }
}

export function isTunnelResponseClosed(
  res: Pick<ServerResponse, "destroyed" | "writableEnded" | "writableFinished"> & {
    socket?: { destroyed?: boolean } | null;
  },
): boolean {
  return Boolean(
    res.destroyed || res.writableEnded || res.writableFinished || res.socket?.destroyed,
  );
}

export function isTunnelClientDisconnectError(
  err: unknown,
  req: Pick<IncomingMessage, "destroyed">,
  res: Pick<ServerResponse, "destroyed" | "writableEnded">,
  signal: AbortSignal,
): boolean {
  if (!(signal.aborted || req.destroyed || res.destroyed || res.writableEnded)) {
    return false;
  }
  const code = (err as { code?: unknown } | null)?.code;
  const name = err instanceof Error ? err.name : "";
  const message = err instanceof Error ? err.message : "";
  return (
    code === "ERR_STREAM_PREMATURE_CLOSE" ||
    code === "ERR_STREAM_DESTROYED" ||
    code === "ERR_STREAM_WRITE_AFTER_END" ||
    code === "ECONNRESET" ||
    code === "EPIPE" ||
    code === "ABORT_ERR" ||
    name === "AbortError" ||
    message === "Premature close" ||
    message === "Cannot pipe to a closed or destroyed stream"
  );
}

/**
 * Pipe a Fetch `Response` to a local TLS tunnel `ServerResponse`, cancelling the body and
 * returning cleanly if the remote client already disconnected before or during streaming (T-1892).
 */
export async function writeTunnelFetchResponse(
  res: ServerResponse,
  response: Response,
  signal: AbortSignal,
): Promise<void> {
  if (signal.aborted || isTunnelResponseClosed(res)) {
    await response.body?.cancel?.().catch(() => undefined);
    return;
  }
  if (!res.headersSent) {
    res.statusCode = response.status;
    const setCookies =
      (response.headers as Headers & { getSetCookie?: () => string[] }).getSetCookie?.() ?? [];
    response.headers.forEach((value, key) => {
      const lower = key.toLowerCase();
      if (lower === "set-cookie" || isHopByHopHeader(lower)) return;
      res.setHeader(key, value);
    });
    if (setCookies.length > 0) {
      res.setHeader("set-cookie", setCookies);
    }
  }
  if (!response.body) {
    if (!isTunnelResponseClosed(res)) res.end();
    return;
  }
  if (signal.aborted || isTunnelResponseClosed(res)) {
    await response.body.cancel().catch(() => undefined);
    return;
  }
  const nodeBody = Readable.fromWeb(
    response.body as Parameters<typeof Readable.fromWeb>[0],
  );
  await pipeline(nodeBody, res);
}
