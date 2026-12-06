import {
  createCipheriv,
  createDecipheriv,
  createHash,
  createHmac,
  createPublicKey,
  diffieHellman,
  generateKeyPairSync,
  hkdfSync,
  randomBytes,
  timingSafeEqual,
  type KeyObject,
} from "node:crypto";
import { EventEmitter } from "node:events";
import WebSocket, { type RawData } from "ws";

import { MAX_PEER_FRAME_BYTES } from "./protocol";

export const E2E_PROTOCOL_VERSION = 1;
export const E2E_HKDF_INFO_PREFIX = "nexus-peer-e2e/1";
export const E2E_HANDSHAKE_TIMEOUT_MS = 10_000;
export const E2E_CLOSE_AUTH_FAILED = 4401;
export const E2E_CLOSE_PAYLOAD_TOO_LARGE = 1009;
export const E2E_CLOSE_TIMEOUT = 4408;
export const E2E_CLOSE_BUFFER_OVERFLOW = 1008;
export const E2E_MAX_PENDING_INBOUND_FRAMES = 64;
export const E2E_MAX_PENDING_INBOUND_BYTES = 1024 * 1024;

export const E2E_DIRECTION_I2R = 0;
export const E2E_DIRECTION_R2I = 1;
export const E2E_KEY_BYTES = 32;
export const E2E_NONCE_BYTES = 12;
export const E2E_TAG_BYTES = 16;
export const E2E_MAX_COUNTER = 0x1_0000_0000; // 2^32

const X25519_SPKI_PREFIX = Buffer.from("302a300506032b656e032100", "hex");
const BASE64URL_REGEX = /^[A-Za-z0-9_-]+$/;
const ZERO_32 = Buffer.alloc(32);
const guardedErrorSockets = new WeakSet<PeerSocket>();

/**
 * Attach an idempotent lifetime `error` listener to a WebSocket or `PeerSocket` so malformed frames
 * or transport errors during CONNECTING/OPEN/CLOSING never become uncaught EventEmitter errors.
 * Disarms only when the socket actually emits `close`.
 */
export function attachSocketErrorGuard(ws: PeerSocket): void {
  if (ws.readyState === WebSocket.CLOSED || guardedErrorSockets.has(ws)) {
    return;
  }
  guardedErrorSockets.add(ws);
  const onError = () => undefined;
  const onClose = () => {
    ws.removeListener("error", onError);
    guardedErrorSockets.delete(ws);
  };
  ws.on("error", onError);
  ws.once("close", onClose);
}

export interface PeerSocket {
  readonly readyState: number;
  send(data: string | Buffer): void;
  close(code?: number, reason?: string): void;
  terminate(): void;
  on(event: "message", listener: (data: RawData) => void): this;
  on(event: "pong", listener: (data: Buffer) => void): this;
  on(event: "close", listener: (code: number, reason: Buffer) => void): this;
  on(event: "error", listener: (error: Error) => void): this;
  once(event: "message", listener: (data: RawData) => void): this;
  once(event: "pong", listener: (data: Buffer) => void): this;
  once(event: "close", listener: (code: number, reason: Buffer) => void): this;
  once(event: "error", listener: (error: Error) => void): this;
  removeListener(event: "message", listener: (data: RawData) => void): this;
  removeListener(event: "pong", listener: (data: Buffer) => void): this;
  removeListener(event: "close", listener: (code: number, reason: Buffer) => void): this;
  removeListener(event: "error", listener: (error: Error) => void): this;
  emit(event: "message", data: RawData): boolean;
}

export class PeerE2eError extends Error {
  constructor(
    readonly code: "auth_failed" | "timeout" | "closed" | "protocol_error",
    message: string,
    readonly closeCode = E2E_CLOSE_AUTH_FAILED,
  ) {
    super(message);
    this.name = "PeerE2eError";
  }
}

export interface BufferedRawFrame {
  data: Buffer;
  isBinary: boolean;
}

export interface PendingInboundByteBudget {
  tryReserve(bytes: number): boolean;
  release(bytes: number): void;
}

export interface EncryptedPeerSocketKeys {
  sendKey: Buffer;
  recvKey: Buffer;
  sendDirection: 0 | 1;
  recvDirection: 0 | 1;
  maxFrameBytes?: number;
  maxPendingInboundFrames?: number;
  maxPendingInboundBytes?: number;
  pendingByteBudget?: PendingInboundByteBudget;
}

export interface E2eConnectOptions {
  /** 32-byte SHA-256 digest of the pairing/invite token. */
  psk: Buffer;
  handshakeTimeoutMs?: number;
  maxFrameBytes?: number;
  maxPendingInboundFrames?: number;
  maxPendingInboundBytes?: number;
  pendingByteBudget?: PendingInboundByteBudget;
  consumePrebufferedFrames?: () => readonly BufferedRawFrame[];
}

export interface E2eAcceptOptions {
  /** Candidate 32-byte PSKs (SHA-256 token hashes). */
  candidatePsks:
    | readonly Buffer[]
    | (() => Promise<readonly Buffer[]> | readonly Buffer[]);
  handshakeTimeoutMs?: number;
  maxFrameBytes?: number;
  maxPendingInboundFrames?: number;
  maxPendingInboundBytes?: number;
  pendingByteBudget?: PendingInboundByteBudget;
  consumePrebufferedFrames?: () => readonly BufferedRawFrame[];
}

interface DerivedSessionKeys {
  kI2r: Buffer;
  kR2i: Buffer;
  cI: Buffer;
  cR: Buffer;
}

interface ParsedHello {
  ephPubKey: KeyObject;
}

/**
 * Adapter around a connected WebSocket that transparently encrypts outbound frames and
 * decrypts inbound frames using AES-256-GCM with strict monotonic 64-bit counters and
 * direction-bound nonces/AAD. Exposes only the `PeerSocket` subset used by `PeerLinkManager`.
 */
export class EncryptedPeerSocket implements PeerSocket {
  private readonly emitter = new EventEmitter();
  private readonly sendKey: Buffer;
  private readonly recvKey: Buffer;
  private readonly sendDirection: 0 | 1;
  private readonly recvDirection: 0 | 1;
  private readonly sendAad: Buffer;
  private readonly recvAad: Buffer;
  private readonly maxFrameBytes: number;
  private readonly maxPendingInboundFrames: number;
  private readonly maxPendingInboundBytes: number;
  private readonly pendingByteBudget?: PendingInboundByteBudget;
  private sendCounter = 0;
  private recvCounter = 0;
  private closing = false;
  private closed = false;
  private keysZeroized = false;
  private pendingInbound: Buffer[] = [];
  private pendingInboundBytes = 0;
  private flushScheduled = false;

  private readonly onWsMessage: (raw: RawData, isBinary: boolean) => void;
  private readonly onWsPong: (data: Buffer) => void;
  private readonly onWsClose: (code: number, reason: Buffer) => void;
  private readonly onWsError: (error: Error) => void;

  constructor(
    private readonly ws: WebSocket,
    keys: EncryptedPeerSocketKeys,
  ) {
    attachSocketErrorGuard(ws);
    if (keys.sendKey.byteLength !== E2E_KEY_BYTES || keys.recvKey.byteLength !== E2E_KEY_BYTES) {
      throw new Error("E2E session keys must be 32 bytes");
    }
    this.sendKey = Buffer.from(keys.sendKey);
    this.recvKey = Buffer.from(keys.recvKey);
    this.sendDirection = keys.sendDirection;
    this.recvDirection = keys.recvDirection;
    this.sendAad = Buffer.from([this.sendDirection]);
    this.recvAad = Buffer.from([this.recvDirection]);
    this.maxFrameBytes = Math.max(
      E2E_NONCE_BYTES + E2E_TAG_BYTES + 1,
      keys.maxFrameBytes ?? MAX_PEER_FRAME_BYTES,
    );
    this.maxPendingInboundFrames = Math.max(
      1,
      keys.maxPendingInboundFrames ?? E2E_MAX_PENDING_INBOUND_FRAMES,
    );
    this.maxPendingInboundBytes = Math.max(
      1,
      keys.maxPendingInboundBytes ?? E2E_MAX_PENDING_INBOUND_BYTES,
    );
    this.pendingByteBudget = keys.pendingByteBudget;
    if (ws.readyState === WebSocket.CLOSED) {
      this.closed = true;
      this.zeroizeKeys();
    }

    this.onWsMessage = (raw: RawData, isBinary: boolean) => {
      this.handleInboundRaw(raw, isBinary);
    };
    this.onWsPong = (data: Buffer) => {
      if (!this.closed && !this.closing) {
        this.emitter.emit("pong", data);
      }
    };
    this.onWsClose = (code: number, reason: Buffer) => {
      this.closed = true;
      this.closing = true;
      this.clearPendingInbound();
      this.zeroizeKeys();
      this.detachWsListeners();
      this.emitter.emit("close", code, reason);
    };
    this.onWsError = (error: Error) => {
      if (this.emitter.listenerCount("error") > 0) {
        this.emitter.emit("error", error);
      }
    };

    ws.on("message", this.onWsMessage);
    ws.on("pong", this.onWsPong);
    ws.on("close", this.onWsClose);
    ws.on("error", this.onWsError);
  }

  get readyState(): number {
    if (this.closed) return WebSocket.CLOSED;
    if (this.closing && this.ws.readyState === WebSocket.OPEN) {
      return WebSocket.CLOSING;
    }
    return this.ws.readyState;
  }

  send(data: string | Buffer): void {
    if (this.closed || this.closing || this.keysZeroized || this.ws.readyState !== WebSocket.OPEN) {
      throw new Error("cannot send on closed encrypted peer socket");
    }
    if (this.sendCounter >= E2E_MAX_COUNTER) {
      this.failAndClose(E2E_CLOSE_AUTH_FAILED, "rekey required");
      throw new Error("encrypted peer socket counter exhausted");
    }
    const plaintext = Buffer.isBuffer(data) ? data : Buffer.from(data, "utf8");
    const seq = this.sendCounter;
    this.sendCounter += 1;

    const nonce = Buffer.allocUnsafe(E2E_NONCE_BYTES);
    nonce.writeUInt32BE(this.sendDirection, 0);
    nonce.writeBigUInt64BE(BigInt(seq), 4);

    const cipher = createCipheriv("aes-256-gcm", this.sendKey, nonce);
    cipher.setAAD(this.sendAad);
    const ciphertext = Buffer.concat([cipher.update(plaintext), cipher.final()]);
    const tag = cipher.getAuthTag();
    const frame = Buffer.concat([nonce, ciphertext, tag]);

    if (frame.byteLength > this.maxFrameBytes) {
      this.failAndClose(E2E_CLOSE_PAYLOAD_TOO_LARGE, "frame exceeds max size");
      throw new Error("encrypted peer frame exceeds max frame size");
    }

    this.ws.send(frame, { binary: true });
    if (this.sendCounter >= E2E_MAX_COUNTER) {
      this.close(E2E_CLOSE_AUTH_FAILED, "rekey required");
    }
  }

  close(code?: number, reason?: string): void {
    if (this.closed || this.closing) return;
    this.closing = true;
    this.clearPendingInbound();
    this.zeroizeKeys();
    try {
      if (code !== undefined) {
        this.ws.close(code, reason);
      } else {
        this.ws.close();
      }
    } catch {
      try {
        this.ws.terminate();
      } catch {
        /* ignore */
      }
    }
  }

  terminate(): void {
    if (this.closed) return;
    this.closing = true;
    this.clearPendingInbound();
    this.zeroizeKeys();
    try {
      this.ws.terminate();
    } catch {
      /* ignore */
    }
  }

  on(event: "message", listener: (data: RawData) => void): this;
  on(event: "pong", listener: (data: Buffer) => void): this;
  on(event: "close", listener: (code: number, reason: Buffer) => void): this;
  on(event: "error", listener: (error: Error) => void): this;
  on(event: string, listener: (...args: any[]) => void): this {
    this.emitter.on(event, listener);
    if (event === "message") {
      this.schedulePendingFlush();
    }
    return this;
  }

  once(event: "message", listener: (data: RawData) => void): this;
  once(event: "pong", listener: (data: Buffer) => void): this;
  once(event: "close", listener: (code: number, reason: Buffer) => void): this;
  once(event: "error", listener: (error: Error) => void): this;
  once(event: string, listener: (...args: any[]) => void): this {
    this.emitter.once(event, listener);
    if (event === "message") {
      this.schedulePendingFlush();
    }
    return this;
  }

  removeListener(event: "message", listener: (data: RawData) => void): this;
  removeListener(event: "pong", listener: (data: Buffer) => void): this;
  removeListener(event: "close", listener: (code: number, reason: Buffer) => void): this;
  removeListener(event: "error", listener: (error: Error) => void): this;
  removeListener(event: string, listener: (...args: any[]) => void): this {
    this.emitter.removeListener(event, listener);
    return this;
  }

  emit(event: "message", data: RawData): boolean {
    return this.emitter.emit(event, data);
  }

  private schedulePendingFlush(): void {
    if (this.flushScheduled || this.pendingInbound.length === 0) return;
    this.flushScheduled = true;
    queueMicrotask(() => {
      this.flushScheduled = false;
      while (
        !this.closed &&
        !this.closing &&
        this.pendingInbound.length > 0 &&
        this.emitter.listenerCount("message") > 0
      ) {
        const next = this.pendingInbound.shift()!;
        this.pendingInboundBytes = Math.max(0, this.pendingInboundBytes - next.byteLength);
        this.pendingByteBudget?.release(next.byteLength);
        this.emitter.emit("message", next);
      }
    });
  }

  private handleInboundRaw(raw: RawData, isBinary: boolean): void {
    if (this.closed || this.closing || this.keysZeroized) return;

    // Enforce binary-only framing inside the encrypted channel.
    if (!isBinary) {
      this.failAndClose(E2E_CLOSE_AUTH_FAILED);
      return;
    }

    const frame = rawDataToBuffer(raw);

    // Enforce max frame size BEFORE attempting decryption.
    if (frame.byteLength > this.maxFrameBytes) {
      this.failAndClose(E2E_CLOSE_PAYLOAD_TOO_LARGE);
      return;
    }

    if (frame.byteLength < E2E_NONCE_BYTES + E2E_TAG_BYTES) {
      this.failAndClose(E2E_CLOSE_AUTH_FAILED);
      return;
    }

    if (this.recvCounter >= E2E_MAX_COUNTER) {
      this.failAndClose(E2E_CLOSE_AUTH_FAILED);
      return;
    }

    const direction = frame.readUInt32BE(0);
    const seq = frame.readBigUInt64BE(4);
    if (direction !== this.recvDirection || seq !== BigInt(this.recvCounter)) {
      this.failAndClose(E2E_CLOSE_AUTH_FAILED);
      return;
    }

    const nonce = frame.subarray(0, E2E_NONCE_BYTES);
    const tag = frame.subarray(frame.byteLength - E2E_TAG_BYTES);
    const ciphertext = frame.subarray(E2E_NONCE_BYTES, frame.byteLength - E2E_TAG_BYTES);

    let plaintext: Buffer;
    try {
      const decipher = createDecipheriv("aes-256-gcm", this.recvKey, nonce);
      decipher.setAAD(this.recvAad);
      decipher.setAuthTag(tag);
      plaintext = Buffer.concat([decipher.update(ciphertext), decipher.final()]);
    } catch {
      this.failAndClose(E2E_CLOSE_AUTH_FAILED);
      return;
    }

    this.recvCounter += 1;

    if (this.emitter.listenerCount("message") > 0) {
      this.emitter.emit("message", plaintext);
    } else if (
      this.pendingInbound.length < this.maxPendingInboundFrames &&
      this.pendingInboundBytes + plaintext.byteLength <= this.maxPendingInboundBytes &&
      (!this.pendingByteBudget || this.pendingByteBudget.tryReserve(plaintext.byteLength))
    ) {
      this.pendingInboundBytes += plaintext.byteLength;
      this.pendingInbound.push(plaintext);
    } else {
      this.failAndClose(E2E_CLOSE_BUFFER_OVERFLOW, "pending inbound buffer limit exceeded");
      return;
    }

    if (this.recvCounter >= E2E_MAX_COUNTER) {
      this.close(E2E_CLOSE_AUTH_FAILED, "rekey required");
    }
  }

  private clearPendingInbound(): void {
    if (this.pendingInboundBytes > 0) {
      this.pendingByteBudget?.release(this.pendingInboundBytes);
      this.pendingInboundBytes = 0;
    }
    this.pendingInbound.length = 0;
  }

  private failAndClose(code: number, reason?: string): void {
    if (this.closed || this.closing) return;
    this.closing = true;
    this.clearPendingInbound();
    this.zeroizeKeys();
    try {
      if (reason) {
        this.ws.close(code, reason);
      } else {
        this.ws.close(code);
      }
    } catch {
      try {
        this.ws.terminate();
      } catch {
        /* ignore */
      }
    }
  }

  private zeroizeKeys(): void {
    if (this.keysZeroized) return;
    this.keysZeroized = true;
    this.sendKey.fill(0);
    this.recvKey.fill(0);
  }

  private detachWsListeners(): void {
    this.ws.removeListener("message", this.onWsMessage);
    this.ws.removeListener("pong", this.onWsPong);
    this.ws.removeListener("close", this.onWsClose);
    this.ws.removeListener("error", this.onWsError);
  }
}

/**
 * Run the INITIATOR side of the X25519 + PSK-bound HKDF + HMAC-SHA256 handshake over an
 * already-open WebSocket and return an `EncryptedPeerSocket` ready for `peer.auth`.
 */
export function connectEncryptedPeerSocket(
  ws: WebSocket,
  options: E2eConnectOptions,
): Promise<EncryptedPeerSocket> {
  attachSocketErrorGuard(ws);
  if (options.psk.byteLength !== E2E_KEY_BYTES) {
    options.consumePrebufferedFrames?.();
    return Promise.reject(new PeerE2eError("protocol_error", "E2E PSK must be 32 bytes"));
  }
  if (ws.readyState !== WebSocket.OPEN) {
    options.consumePrebufferedFrames?.();
    return Promise.reject(new PeerE2eError("closed", "WebSocket is not open"));
  }

  const psk = Buffer.from(options.psk);
  const maxFrameBytes = options.maxFrameBytes ?? MAX_PEER_FRAME_BYTES;
  const timeoutMs = Math.max(10, options.handshakeTimeoutMs ?? E2E_HANDSHAKE_TIMEOUT_MS);

  return new Promise<EncryptedPeerSocket>((resolve, reject) => {
    let settled = false;
    let state: "awaiting_hello" | "awaiting_confirm" = "awaiting_hello";
    let keyPair: { publicKey: KeyObject; privateKey: KeyObject } | undefined =
      generateKeyPairSync("x25519");
    let transcript: Buffer | undefined;
    let derived: DerivedSessionKeys | undefined;

    const ephPubRaw = exportX25519RawPublicKey(keyPair.publicKey);
    const nonce = randomBytes(32);
    const initHelloJson = JSON.stringify({
      t: "e2e.hello",
      v: E2E_PROTOCOL_VERSION,
      eph: ephPubRaw.toString("base64url"),
      nonce: nonce.toString("base64url"),
    });
    const initHelloBytes = Buffer.from(initHelloJson, "utf8");

    const cleanupSecrets = (keepSessionKeys = false) => {
      psk.fill(0);
      keyPair = undefined;
      if (derived) {
        derived.cI.fill(0);
        derived.cR.fill(0);
        if (!keepSessionKeys) {
          derived.kI2r.fill(0);
          derived.kR2i.fill(0);
        }
      }
    };

    const timer = setTimeout(() => {
      fail(new PeerE2eError("timeout", "E2E handshake timed out", E2E_CLOSE_TIMEOUT));
    }, timeoutMs);
    timer.unref?.();

    const detach = () => {
      clearTimeout(timer);
      ws.removeListener("message", onMessage);
      ws.removeListener("close", onClose);
      ws.removeListener("error", onError);
    };

    const fail = (err: PeerE2eError, closePeer = true) => {
      if (settled) return;
      settled = true;
      detach();
      cleanupSecrets(false);
      if (closePeer && ws.readyState === WebSocket.OPEN) {
        try {
          ws.close(err.closeCode);
        } catch {
          try {
            ws.terminate();
          } catch {
            /* ignore */
          }
        }
      }
      reject(err);
    };

    const onClose = () => {
      fail(new PeerE2eError("closed", "WebSocket closed during E2E handshake"), false);
    };

    const onError = (error: Error) => {
      fail(new PeerE2eError("closed", error.message || "WebSocket error during E2E handshake"), false);
    };

    const onMessage = (raw: RawData, isBinary: boolean) => {
      if (settled) return;
      if (isBinary) {
        fail(new PeerE2eError("auth_failed", "E2E handshake rejected binary frame"));
        return;
      }
      const frameBytes = rawDataToBuffer(raw);
      if (frameBytes.byteLength > maxFrameBytes) {
        fail(
          new PeerE2eError(
            "protocol_error",
            "E2E handshake frame too large",
            E2E_CLOSE_PAYLOAD_TOO_LARGE,
          ),
        );
        return;
      }

      if (state === "awaiting_hello") {
        const parsed = parseHelloFrame(frameBytes);
        if (!parsed || !keyPair) {
          fail(new PeerE2eError("auth_failed", "invalid responder e2e.hello"));
          return;
        }
        let shared: Buffer;
        try {
          shared = computeX25519Shared(keyPair.privateKey, parsed.ephPubKey);
        } catch {
          fail(new PeerE2eError("auth_failed", "invalid responder X25519 key"));
          return;
        } finally {
          keyPair = undefined;
        }

        transcript = computeHandshakeTranscript(initHelloBytes, frameBytes);
        derived = deriveKeysFromShared(shared, psk, transcript);
        shared.fill(0);
        psk.fill(0);

        const macI = computeConfirmMac(derived.cI, transcript);
        derived.cI.fill(0);

        state = "awaiting_confirm";
        try {
          ws.send(JSON.stringify({ t: "e2e.confirm", mac: macI.toString("base64url") }));
        } catch {
          fail(new PeerE2eError("closed", "failed to send e2e.confirm"), false);
        }
        return;
      }

      if (state === "awaiting_confirm") {
        const macBuf = parseConfirmFrame(frameBytes);
        if (!macBuf || !derived || !transcript) {
          fail(new PeerE2eError("auth_failed", "invalid responder e2e.confirm"));
          return;
        }
        const expected = computeConfirmMac(derived.cR, transcript);
        derived.cR.fill(0);
        if (!constantTimeEqual32(macBuf, expected)) {
          fail(new PeerE2eError("auth_failed", "responder E2E confirmation failed"));
          return;
        }

        settled = true;
        detach();
        const session = new EncryptedPeerSocket(ws, {
          sendKey: derived.kI2r,
          recvKey: derived.kR2i,
          sendDirection: E2E_DIRECTION_I2R,
          recvDirection: E2E_DIRECTION_R2I,
          maxFrameBytes,
          maxPendingInboundFrames: options.maxPendingInboundFrames,
          maxPendingInboundBytes: options.maxPendingInboundBytes,
          pendingByteBudget: options.pendingByteBudget,
        });
        cleanupSecrets(true);
        derived.kI2r.fill(0);
        derived.kR2i.fill(0);
        resolve(session);
      }
    };

    const prebuffered = options.consumePrebufferedFrames?.() ?? [];
    ws.on("message", onMessage);
    ws.once("close", onClose);
    ws.once("error", onError);

    try {
      ws.send(initHelloJson);
    } catch {
      fail(new PeerE2eError("closed", "failed to send initiator e2e.hello"), false);
      return;
    }

    for (const frame of prebuffered) {
      if (settled) break;
      onMessage(frame.data, frame.isBinary);
    }
  });
}

/**
 * Run the RESPONDER side of the X25519 + PSK-bound HKDF + HMAC-SHA256 handshake over an
 * already-open WebSocket and return an `EncryptedPeerSocket`.
 *
 * Checks every candidate PSK in constant time; if none match, closes with `4401` and no detail.
 */
export function acceptEncryptedPeerSocket(
  ws: WebSocket,
  options: E2eAcceptOptions,
): Promise<EncryptedPeerSocket> {
  attachSocketErrorGuard(ws);
  if (ws.readyState !== WebSocket.OPEN) {
    options.consumePrebufferedFrames?.();
    return Promise.reject(new PeerE2eError("closed", "WebSocket is not open"));
  }

  const maxFrameBytes = options.maxFrameBytes ?? MAX_PEER_FRAME_BYTES;
  const timeoutMs = Math.max(10, options.handshakeTimeoutMs ?? E2E_HANDSHAKE_TIMEOUT_MS);

  return new Promise<EncryptedPeerSocket>((resolve, reject) => {
    let settled = false;
    let state: "awaiting_hello" | "awaiting_confirm" | "verifying" = "awaiting_hello";
    let sharedSecret: Buffer | undefined;
    let transcript: Buffer | undefined;

    const timer = setTimeout(() => {
      fail(new PeerE2eError("timeout", "E2E handshake timed out", E2E_CLOSE_TIMEOUT));
    }, timeoutMs);
    timer.unref?.();

    const zeroizeShared = () => {
      if (sharedSecret) {
        sharedSecret.fill(0);
        sharedSecret = undefined;
      }
    };

    const detach = () => {
      clearTimeout(timer);
      ws.removeListener("message", onMessage);
      ws.removeListener("close", onClose);
      ws.removeListener("error", onError);
    };

    const fail = (err: PeerE2eError, closePeer = true) => {
      if (settled) return;
      settled = true;
      detach();
      zeroizeShared();
      if (closePeer && ws.readyState === WebSocket.OPEN) {
        try {
          ws.close(err.closeCode);
        } catch {
          try {
            ws.terminate();
          } catch {
            /* ignore */
          }
        }
      }
      reject(err);
    };

    const onClose = () => {
      fail(new PeerE2eError("closed", "WebSocket closed during E2E handshake"), false);
    };

    const onError = (error: Error) => {
      fail(new PeerE2eError("closed", error.message || "WebSocket error during E2E handshake"), false);
    };

    const onMessage = (raw: RawData, isBinary: boolean) => {
      if (settled) return;
      if (isBinary) {
        fail(new PeerE2eError("auth_failed", "E2E handshake rejected binary frame"));
        return;
      }
      const frameBytes = rawDataToBuffer(raw);
      if (frameBytes.byteLength > maxFrameBytes) {
        fail(
          new PeerE2eError(
            "protocol_error",
            "E2E handshake frame too large",
            E2E_CLOSE_PAYLOAD_TOO_LARGE,
          ),
        );
        return;
      }

      if (state === "awaiting_hello") {
        const parsed = parseHelloFrame(frameBytes);
        if (!parsed) {
          fail(new PeerE2eError("auth_failed", "invalid initiator e2e.hello"));
          return;
        }
        const kp = generateKeyPairSync("x25519");
        let computedShared: Buffer;
        try {
          computedShared = computeX25519Shared(kp.privateKey, parsed.ephPubKey);
        } catch {
          fail(new PeerE2eError("auth_failed", "invalid initiator X25519 key"));
          return;
        }
        sharedSecret = computedShared;

        const respEphRaw = exportX25519RawPublicKey(kp.publicKey);
        const respNonce = randomBytes(32);
        const respHelloJson = JSON.stringify({
          t: "e2e.hello",
          v: E2E_PROTOCOL_VERSION,
          eph: respEphRaw.toString("base64url"),
          nonce: respNonce.toString("base64url"),
        });
        const respHelloBytes = Buffer.from(respHelloJson, "utf8");
        transcript = computeHandshakeTranscript(frameBytes, respHelloBytes);
        state = "awaiting_confirm";

        try {
          ws.send(respHelloJson);
        } catch {
          fail(new PeerE2eError("closed", "failed to send responder e2e.hello"), false);
        }
        return;
      }

      if (state === "awaiting_confirm") {
        const macBuf = parseConfirmFrame(frameBytes);
        if (!macBuf || !sharedSecret || !transcript) {
          fail(new PeerE2eError("auth_failed", "invalid initiator e2e.confirm"));
          return;
        }
        state = "verifying";
        const capturedShared = sharedSecret;
        const capturedTranscript = transcript;

        void Promise.resolve(
          typeof options.candidatePsks === "function"
            ? options.candidatePsks()
            : options.candidatePsks,
        )
          .then((candidates) => {
            if (settled) return;

            let matched: DerivedSessionKeys | undefined;
            for (const candidate of candidates) {
              if (candidate.byteLength !== E2E_KEY_BYTES) continue;
              const derived = deriveKeysFromShared(capturedShared, candidate, capturedTranscript);
              const expectedMacI = computeConfirmMac(derived.cI, capturedTranscript);
              derived.cI.fill(0);
              const isMatch = constantTimeEqual32(macBuf, expectedMacI);
              if (isMatch && !matched) {
                matched = derived;
              } else {
                derived.kI2r.fill(0);
                derived.kR2i.fill(0);
                derived.cR.fill(0);
              }
            }

            zeroizeShared();
            if (!matched) {
              fail(new PeerE2eError("auth_failed", "E2E PSK verification failed", E2E_CLOSE_AUTH_FAILED));
              return;
            }

            if (ws.readyState !== WebSocket.OPEN) {
              matched.kI2r.fill(0);
              matched.kR2i.fill(0);
              matched.cR.fill(0);
              fail(new PeerE2eError("closed", "WebSocket closed before e2e.confirm reply"), false);
              return;
            }

            const macR = computeConfirmMac(matched.cR, capturedTranscript);
            matched.cR.fill(0);

            settled = true;
            detach();
            try {
              ws.send(JSON.stringify({ t: "e2e.confirm", mac: macR.toString("base64url") }));
            } catch {
              matched.kI2r.fill(0);
              matched.kR2i.fill(0);
              reject(new PeerE2eError("closed", "failed to send responder e2e.confirm"));
              return;
            }

            const session = new EncryptedPeerSocket(ws, {
              sendKey: matched.kR2i,
              recvKey: matched.kI2r,
              sendDirection: E2E_DIRECTION_R2I,
              recvDirection: E2E_DIRECTION_I2R,
              maxFrameBytes,
              maxPendingInboundFrames: options.maxPendingInboundFrames,
              maxPendingInboundBytes: options.maxPendingInboundBytes,
              pendingByteBudget: options.pendingByteBudget,
            });
            matched.kI2r.fill(0);
            matched.kR2i.fill(0);
            resolve(session);
          })
          .catch(() => {
            fail(new PeerE2eError("auth_failed", "candidate PSK lookup failed", E2E_CLOSE_AUTH_FAILED));
          });
        return;
      }

      // Unexpected extra frame while verifying `e2e.confirm`.
      fail(new PeerE2eError("auth_failed", "unexpected frame during E2E verification"));
    };

    const prebuffered = options.consumePrebufferedFrames?.() ?? [];
    ws.on("message", onMessage);
    ws.once("close", onClose);
    ws.once("error", onError);

    for (const frame of prebuffered) {
      if (settled) break;
      onMessage(frame.data, frame.isBinary);
    }
  });
}

function exportX25519RawPublicKey(publicKey: KeyObject): Buffer {
  const spki = publicKey.export({ format: "der", type: "spki" });
  if (spki.byteLength !== 44 || !spki.subarray(0, 12).equals(X25519_SPKI_PREFIX)) {
    throw new Error("unexpected X25519 SPKI export format");
  }
  return Buffer.from(spki.subarray(12));
}

function importX25519RawPublicKey(raw: Buffer): KeyObject {
  if (raw.byteLength !== 32) {
    throw new Error("X25519 public key must be 32 bytes");
  }
  return createPublicKey({
    key: Buffer.concat([X25519_SPKI_PREFIX, raw]),
    format: "der",
    type: "spki",
  });
}

function computeX25519Shared(privateKey: KeyObject, peerPublicKey: KeyObject): Buffer {
  const shared = diffieHellman({ privateKey, publicKey: peerPublicKey });
  if (shared.byteLength !== 32 || timingSafeEqual(shared, ZERO_32)) {
    shared.fill(0);
    throw new Error("invalid X25519 shared secret");
  }
  return shared;
}

function computeHandshakeTranscript(initHelloBytes: Buffer, respHelloBytes: Buffer): Buffer {
  return createHash("sha256").update(initHelloBytes).update(respHelloBytes).digest();
}

function deriveKeysFromShared(
  shared: Buffer,
  psk: Buffer,
  transcript: Buffer,
): DerivedSessionKeys {
  const info = Buffer.concat([Buffer.from(E2E_HKDF_INFO_PREFIX, "utf8"), transcript]);
  const okm = Buffer.from(hkdfSync("sha256", shared, psk, info, E2E_KEY_BYTES * 4));
  const kI2r = Buffer.from(okm.subarray(0, E2E_KEY_BYTES));
  const kR2i = Buffer.from(okm.subarray(E2E_KEY_BYTES, E2E_KEY_BYTES * 2));
  const cI = Buffer.from(okm.subarray(E2E_KEY_BYTES * 2, E2E_KEY_BYTES * 3));
  const cR = Buffer.from(okm.subarray(E2E_KEY_BYTES * 3, E2E_KEY_BYTES * 4));
  okm.fill(0);
  return { kI2r, kR2i, cI, cR };
}

function computeConfirmMac(confirmKey: Buffer, transcript: Buffer): Buffer {
  return createHmac("sha256", confirmKey).update(transcript).digest();
}

function constantTimeEqual32(a: Buffer, b: Buffer): boolean {
  return a.byteLength === 32 && b.byteLength === 32 && timingSafeEqual(a, b);
}

function decodeExactBase64Url32(value: unknown): Buffer | null {
  if (typeof value !== "string" || !BASE64URL_REGEX.test(value)) return null;
  const buf = Buffer.from(value, "base64url");
  if (buf.byteLength !== 32 || buf.toString("base64url") !== value) return null;
  return buf;
}

function parseHelloFrame(frameBytes: Buffer): ParsedHello | null {
  let parsed: unknown;
  try {
    parsed = JSON.parse(frameBytes.toString("utf8"));
  } catch {
    return null;
  }
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) return null;
  const obj = parsed as Record<string, unknown>;
  if (obj.t !== "e2e.hello" || obj.v !== E2E_PROTOCOL_VERSION) return null;
  const ephRaw = decodeExactBase64Url32(obj.eph);
  const nonceRaw = decodeExactBase64Url32(obj.nonce);
  if (!ephRaw || !nonceRaw) return null;
  try {
    return { ephPubKey: importX25519RawPublicKey(ephRaw) };
  } catch {
    return null;
  }
}

function parseConfirmFrame(frameBytes: Buffer): Buffer | null {
  let parsed: unknown;
  try {
    parsed = JSON.parse(frameBytes.toString("utf8"));
  } catch {
    return null;
  }
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) return null;
  const obj = parsed as Record<string, unknown>;
  if (obj.t !== "e2e.confirm") return null;
  return decodeExactBase64Url32(obj.mac);
}

export function rawDataToBuffer(raw: RawData): Buffer {
  if (Buffer.isBuffer(raw)) return raw;
  if (Array.isArray(raw)) return Buffer.concat(raw);
  return Buffer.from(raw);
}
