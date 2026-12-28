import { randomBytes } from "node:crypto";
import type { IncomingMessage } from "node:http";
import type { Duplex } from "node:stream";
import type { Client } from "@libsql/client";
import WebSocket, { WebSocketServer, type RawData } from "ws";
import { computeSpkiFingerprint, verifyNodeStatement } from "../peer/nodeIdentity";
import { authenticatePeerRelayMember } from "../peer/store";
import {
  DEFAULT_TUNNEL_AUTH_TIMEOUT_MS,
  TUNNEL_CLOSE_AUTH_FAILED,
  TUNNEL_CLOSE_FORBIDDEN,
  TUNNEL_CLOSE_OVERFLOW,
  TUNNEL_CLOSE_REPLACED,
  TUNNEL_CLOSE_TIMEOUT,
  TUNNEL_NODE_ID_REGEX,
} from "./tunnelProtocol";

export const RELAY_BUS_WS_PATH = "/api/v1/relay/bus";
export const MAX_OPAQUE_PAYLOAD_B64_BYTES = 1024 * 1024;
export const MAX_RELAY_BUS_FRAME_BYTES = MAX_OPAQUE_PAYLOAD_B64_BYTES + 16 * 1024;
export const MAX_QUEUED_PER_NODE = 64;
export const MAX_QUEUED_BYTES_PER_NODE = 4 * 1024 * 1024;
export const MAX_OFFLINE_QUEUED_NODES = 128;
export const MAX_PENDING_PER_NODE = 64;

export interface RelayBusOptions {
  db: () => Promise<Client> | Client;
  enabled: boolean;
  requireToken?: boolean;
  authTimeoutMs?: number;
}

export type RelayBusFrame =
  | { t: "bus.challenge"; nonce: string }
  | {
      t: "bus.register";
      nodeId: string;
      keyEpoch: number;
      publicKeySpkiB64: string;
      signatureB64: string;
      previousKeySignatureB64?: string;
    }
  | { t: "bus.registered"; nodeId: string }
  | { t: "bus.send"; id: string; toNodeId: string; payloadB64: string }
  | { t: "bus.receive"; id: string; fromNodeId: string; payloadB64: string }
  | {
      t: "bus.ack";
      id: string;
      fromNodeId?: string;
      status?: "forwarded" | "queued" | "acked" | "rejected";
      reason?: string;
    };

export function buildRelayBusStatement(nodeId: string, keyEpoch: number, nonce: string): string {
  return `nexus-relay-bus-v1|${nodeId}|${keyEpoch}|${nonce}`;
}

interface ActiveBusNode {
  nodeId: string;
  ws: WebSocket;
  memberId?: string;
}

interface QueuedOpaqueEnvelope {
  id: string;
  fromNodeId: string;
  payloadB64: string;
  bytes: number;
}

interface PendingDelivery {
  fromNodeId: string;
  toNodeId: string;
}

function sendJson(ws: WebSocket, frame: RelayBusFrame): void {
  if (ws.readyState !== WebSocket.OPEN) return;
  try {
    ws.send(JSON.stringify(frame));
  } catch {
    // Ignore write failure on closing socket.
  }
}

function isValidMessageId(raw: unknown): raw is string {
  return (
    typeof raw === "string" &&
    raw.length > 0 &&
    raw.length <= 128 &&
    !/[\r\n\0]/.test(raw)
  );
}

/**
 * Opaque bus-contract forwarder (`register` / `send` / `receive` / `ack`) embedded in any
 * Nexus node with the relay role enabled. Never decodes, parses, or logs `payloadB64`.
 */
export class RelayBusHub {
  private readonly opts: RelayBusOptions;
  private readonly wss = new WebSocketServer({
    noServer: true,
    maxPayload: MAX_RELAY_BUS_FRAME_BYTES,
  });
  private readonly nodes = new Map<string, ActiveBusNode>();
  private readonly pendingAuthSockets = new Set<WebSocket>();
  private readonly queues = new Map<string, { items: QueuedOpaqueEnvelope[]; bytes: number }>();
  private readonly pendingByReceiver = new Map<string, Map<string, PendingDelivery>>();
  private stopped = false;

  constructor(opts: RelayBusOptions) {
    this.opts = opts;
  }

  getStats(): { connectedNodes: number; queuedEnvelopes: number } {
    let queuedEnvelopes = 0;
    for (const q of this.queues.values()) queuedEnvelopes += q.items.length;
    return { connectedNodes: this.nodes.size, queuedEnvelopes };
  }

  async handleUpgrade(req: IncomingMessage, socket: Duplex, head: Buffer): Promise<void> {
    if (this.stopped || !this.opts.enabled) {
      socket.write("HTTP/1.1 404 Not Found\r\nConnection: close\r\nContent-Length: 0\r\n\r\n");
      socket.destroy();
      return;
    }

    let memberId: string | undefined;
    if (this.opts.requireToken) {
      const authHeader = typeof req.headers.authorization === "string" ? req.headers.authorization : "";
      const token = authHeader.startsWith("Bearer ") ? authHeader.slice(7).trim() : "";
      if (!token) {
        socket.write("HTTP/1.1 401 Unauthorized\r\nConnection: close\r\nContent-Length: 0\r\n\r\n");
        socket.destroy();
        return;
      }
      const db = await this.opts.db();
      const member = await authenticatePeerRelayMember(db, token);
      if (!member) {
        socket.write("HTTP/1.1 403 Forbidden\r\nConnection: close\r\nContent-Length: 0\r\n\r\n");
        socket.destroy();
        return;
      }
      memberId = member.memberId;
    }

    this.wss.handleUpgrade(req, socket, head, (ws) => {
      this.attachSocket(ws, memberId);
    });
  }

  revokeMember(memberId: string): void {
    for (const [nodeId, node] of this.nodes.entries()) {
      if (node.memberId === memberId) {
        this.nodes.delete(nodeId);
        try {
          node.ws.close(TUNNEL_CLOSE_FORBIDDEN, "member_revoked");
        } catch {
          node.ws.terminate();
        }
      }
    }
  }

  async stop(): Promise<void> {
    this.stopped = true;
    for (const ws of [...this.pendingAuthSockets]) {
      this.pendingAuthSockets.delete(ws);
      try {
        ws.terminate();
      } catch {
        // ignore
      }
    }
    for (const node of this.nodes.values()) {
      try {
        node.ws.close(1001, "relay_stopping");
      } catch {
        node.ws.terminate();
      }
    }
    this.nodes.clear();
    this.queues.clear();
    this.pendingByReceiver.clear();
    await new Promise<void>((resolve) => this.wss.close(() => resolve()));
  }

  private attachSocket(ws: WebSocket, memberId: string | undefined): void {
    const nonce = randomBytes(24).toString("base64url");
    let registeredNodeId: string | undefined;
    let settledAuth = false;
    let authInFlight = false;
    this.pendingAuthSockets.add(ws);

    const authTimeout = setTimeout(() => {
      if (!settledAuth) {
        ws.close(TUNNEL_CLOSE_TIMEOUT, "auth_timeout");
      }
    }, this.opts.authTimeoutMs ?? DEFAULT_TUNNEL_AUTH_TIMEOUT_MS);
    authTimeout.unref?.();

    ws.on("close", () => {
      clearTimeout(authTimeout);
      this.pendingAuthSockets.delete(ws);
      if (registeredNodeId) {
        const current = this.nodes.get(registeredNodeId);
        if (current?.ws === ws) {
          this.nodes.delete(registeredNodeId);
          this.pendingByReceiver.delete(registeredNodeId);
        }
      }
    });

    ws.on("message", (raw: RawData) => {
      const text = typeof raw === "string" ? raw : Buffer.from(raw as Buffer).toString("utf8");
      if (Buffer.byteLength(text, "utf8") > MAX_RELAY_BUS_FRAME_BYTES) {
        ws.close(TUNNEL_CLOSE_OVERFLOW, "frame_too_large");
        return;
      }
      let frame: unknown;
      try {
        frame = JSON.parse(text);
      } catch {
        ws.close(TUNNEL_CLOSE_AUTH_FAILED, "invalid_json");
        return;
      }
      if (!frame || typeof frame !== "object" || typeof (frame as { t?: unknown }).t !== "string") {
        ws.close(TUNNEL_CLOSE_AUTH_FAILED, "invalid_frame");
        return;
      }

      if (!registeredNodeId) {
        if (authInFlight) {
          ws.close(TUNNEL_CLOSE_AUTH_FAILED, "concurrent_auth_frame");
          return;
        }
        authInFlight = true;
        void this.handleRegister(ws, frame as Record<string, unknown>, nonce, memberId)
          .then((nodeId) => {
            authInFlight = false;
            if (!nodeId) return;
            settledAuth = true;
            this.pendingAuthSockets.delete(ws);
            clearTimeout(authTimeout);
            registeredNodeId = nodeId;
          })
          .catch(() => {
            authInFlight = false;
            ws.close(TUNNEL_CLOSE_AUTH_FAILED, "auth_error");
          });
        return;
      }

      this.handleAuthenticatedFrame(registeredNodeId, ws, frame as Record<string, unknown>);
    });

    sendJson(ws, { t: "bus.challenge", nonce });
  }

  private async handleRegister(
    ws: WebSocket,
    frame: Record<string, unknown>,
    nonce: string,
    memberId: string | undefined,
  ): Promise<string | undefined> {
    if (frame.t !== "bus.register") {
      ws.close(TUNNEL_CLOSE_AUTH_FAILED, "expected_bus_register");
      return undefined;
    }
    const nodeId = typeof frame.nodeId === "string" ? frame.nodeId.trim() : "";
    const keyEpoch = typeof frame.keyEpoch === "number" ? frame.keyEpoch : NaN;
    const publicKeySpkiB64 = typeof frame.publicKeySpkiB64 === "string" ? frame.publicKeySpkiB64 : "";
    const signatureB64 = typeof frame.signatureB64 === "string" ? frame.signatureB64 : "";
    if (
      !TUNNEL_NODE_ID_REGEX.test(nodeId) ||
      !Number.isInteger(keyEpoch) ||
      keyEpoch < 1 ||
      !publicKeySpkiB64 ||
      !signatureB64
    ) {
      ws.close(TUNNEL_CLOSE_AUTH_FAILED, "invalid_register_fields");
      return undefined;
    }

    const statement = buildRelayBusStatement(nodeId, keyEpoch, nonce);
    if (!verifyNodeStatement(statement, signatureB64, publicKeySpkiB64)) {
      ws.close(TUNNEL_CLOSE_AUTH_FAILED, "invalid_signature");
      return undefined;
    }

    const fingerprint = computeSpkiFingerprint(publicKeySpkiB64);
    const db = await this.opts.db();
    const existing = await db.execute({
      sql: `SELECT public_key_spki_b64, public_key_fingerprint, key_epoch
            FROM gateway_remote_tunnel_nodes WHERE node_id = ?`,
      args: [nodeId],
    });
    if (existing.rows.length > 0) {
      const row = existing.rows[0]!;
      const storedFp = String(row.public_key_fingerprint ?? "");
      const storedEpoch = Number(row.key_epoch ?? 0);
      const storedSpki = String(row.public_key_spki_b64 ?? "");
      if (storedFp !== fingerprint) {
        const prevSig =
          typeof frame.previousKeySignatureB64 === "string" ? frame.previousKeySignatureB64 : "";
        if (
          keyEpoch <= storedEpoch ||
          !prevSig ||
          !verifyNodeStatement(statement, prevSig, storedSpki)
        ) {
          ws.close(TUNNEL_CLOSE_FORBIDDEN, "node_key_mismatch");
          return undefined;
        }
        await db.execute({
          sql: `UPDATE gateway_remote_tunnel_nodes
                SET public_key_spki_b64 = ?, public_key_fingerprint = ?, key_epoch = ?
                WHERE node_id = ?`,
          args: [publicKeySpkiB64, fingerprint, keyEpoch, nodeId],
        });
      }
    } else {
      await db.execute({
        sql: `INSERT INTO gateway_remote_tunnel_nodes
              (node_id, public_key_spki_b64, public_key_fingerprint, key_epoch, first_seen_at, last_seen_at)
              VALUES (?, ?, ?, ?, 0, 0)`,
        args: [nodeId, publicKeySpkiB64, fingerprint, keyEpoch],
      });
    }

    if (this.stopped || ws.readyState !== WebSocket.OPEN) {
      return undefined;
    }

    const prev = this.nodes.get(nodeId);
    if (prev && prev.ws !== ws) {
      try {
        prev.ws.close(TUNNEL_CLOSE_REPLACED, "replaced");
      } catch {
        prev.ws.terminate();
      }
    }
    this.pendingByReceiver.delete(nodeId);
    this.nodes.set(nodeId, { nodeId, ws, memberId });
    sendJson(ws, { t: "bus.registered", nodeId });
    this.flushQueue(nodeId, ws);
    return nodeId;
  }

  private handleAuthenticatedFrame(
    fromNodeId: string,
    ws: WebSocket,
    frame: Record<string, unknown>,
  ): void {
    if (frame.t === "bus.send") {
      const id = frame.id;
      const toNodeId = typeof frame.toNodeId === "string" ? frame.toNodeId.trim() : "";
      const payloadB64 = frame.payloadB64;
      if (!isValidMessageId(id) || !TUNNEL_NODE_ID_REGEX.test(toNodeId) || typeof payloadB64 !== "string") {
        if (isValidMessageId(id)) {
          sendJson(ws, { t: "bus.ack", id, status: "rejected", reason: "invalid_envelope" });
        }
        return;
      }
      const bytes = Buffer.byteLength(payloadB64, "utf8");
      if (bytes === 0 || bytes > MAX_OPAQUE_PAYLOAD_B64_BYTES) {
        sendJson(ws, { t: "bus.ack", id, status: "rejected", reason: "payload_size_out_of_bounds" });
        return;
      }

      const target = this.nodes.get(toNodeId);
      if (target && target.ws.readyState === WebSocket.OPEN) {
        let pending = this.pendingByReceiver.get(toNodeId);
        if (!pending) {
          pending = new Map();
          this.pendingByReceiver.set(toNodeId, pending);
        }
        const pendingKey = `${fromNodeId}:${id}`;
        if (!pending.has(pendingKey) && pending.size >= MAX_PENDING_PER_NODE) {
          sendJson(ws, { t: "bus.ack", id, status: "rejected", reason: "receiver_pending_full" });
          return;
        }
        pending.set(pendingKey, { fromNodeId, toNodeId });
        sendJson(target.ws, { t: "bus.receive", id, fromNodeId, payloadB64 });
        sendJson(ws, { t: "bus.ack", id, status: "forwarded" });
        return;
      }

      let queue = this.queues.get(toNodeId);
      if (!queue) {
        if (this.queues.size >= MAX_OFFLINE_QUEUED_NODES) {
          sendJson(ws, { t: "bus.ack", id, status: "rejected", reason: "queue_full" });
          return;
        }
        queue = { items: [], bytes: 0 };
        this.queues.set(toNodeId, queue);
      }
      if (
        queue.items.length >= MAX_QUEUED_PER_NODE ||
        queue.bytes + bytes > MAX_QUEUED_BYTES_PER_NODE
      ) {
        sendJson(ws, { t: "bus.ack", id, status: "rejected", reason: "queue_full" });
        return;
      }
      queue.items.push({ id, fromNodeId, payloadB64, bytes });
      queue.bytes += bytes;
      sendJson(ws, { t: "bus.ack", id, status: "queued" });
      return;
    }

    if (frame.t === "bus.ack") {
      const id = frame.id;
      if (!isValidMessageId(id)) return;
      const pending = this.pendingByReceiver.get(fromNodeId);
      if (!pending) return;
      const explicitSender =
        typeof frame.fromNodeId === "string" ? frame.fromNodeId.trim() : "";
      let matchedKey: string | undefined;
      if (explicitSender) {
        const key = `${explicitSender}:${id}`;
        if (pending.has(key)) matchedKey = key;
      } else {
        const suffix = `:${id}`;
        for (const key of pending.keys()) {
          if (key.endsWith(suffix)) {
            matchedKey = key;
            break;
          }
        }
      }
      if (!matchedKey) return;
      const entry = pending.get(matchedKey)!;
      pending.delete(matchedKey);
      if (pending.size === 0) this.pendingByReceiver.delete(fromNodeId);
      const sender = this.nodes.get(entry.fromNodeId);
      if (sender && sender.ws.readyState === WebSocket.OPEN) {
        sendJson(sender.ws, { t: "bus.ack", id, status: "acked" });
      }
    }
  }

  private flushQueue(nodeId: string, ws: WebSocket): void {
    const queue = this.queues.get(nodeId);
    if (!queue || queue.items.length === 0) return;
    let pending = this.pendingByReceiver.get(nodeId);
    if (!pending) {
      pending = new Map();
      this.pendingByReceiver.set(nodeId, pending);
    }
    while (queue.items.length > 0 && pending.size < MAX_PENDING_PER_NODE) {
      const next = queue.items.shift()!;
      queue.bytes -= next.bytes;
      pending.set(`${next.fromNodeId}:${next.id}`, { fromNodeId: next.fromNodeId, toNodeId: nodeId });
      sendJson(ws, {
        t: "bus.receive",
        id: next.id,
        fromNodeId: next.fromNodeId,
        payloadB64: next.payloadB64,
      });
    }
    if (queue.items.length === 0) {
      this.queues.delete(nodeId);
    }
  }
}
