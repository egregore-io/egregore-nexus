import { existsSync, watch, type FSWatcher } from "node:fs";
import { stat } from "node:fs/promises";
import { homedir } from "node:os";
import { basename, dirname, join } from "node:path";

import type { Client, Row } from "@libsql/client";

import {
  createDaemonPushAgentSessionRelay,
  sharedDaemonPushConnector,
  type DaemonPushConnector,
} from "@server/agui/daemonPushRelay.mjs";
import {
  createMaterializedTurnRelay,
  recordAgentSessionLiveEventSnapshot,
  type TurnCursor,
} from "@server/agui/agentSessionProjection";
import {
  GatewayStreamDb,
  resolveGatewayStreamDbPath,
  STREAM_DB_FILENAME,
} from "@server/store/streamDb";
import {
  sessionFanout,
  type SessionFanoutFrame,
  type SessionFanoutHub,
} from "@server/stream/sessionFanout";
import type { RelayFactory, RealtimeRelayOptions } from "@server/agui/relayTypes";
import type { WsEvent } from "@shared/types";

const STREAM_STORE_FILE = STREAM_DB_FILENAME;
const DEFAULT_HEARTBEAT_MS = 1500;

type WatchFactory = (
  path: string,
  listener: (eventType: string, filename: string | Buffer | null) => void,
) => FSWatcherLike;

interface FSWatcherLike {
  close(): void;
}

export interface StreamStoreDoorbell {
  subscribe(listener: () => void): () => void;
  close(): void;
}

interface DoorbellDeps {
  watch?: WatchFactory;
  debounceMs?: number;
}

interface StreamStoreRelayDeps {
  storePath?: string;
  client?: Client;
  clientFactory?: (storePath: string) => Client | Promise<Client>;
  epochFactory?: (storePath: string) => Promise<string | null>;
  doorbell?: StreamStoreDoorbell;
  heartbeatMs?: number;
  /** Backwards-compatible test alias for the heartbeat cadence. */
  pollMs?: number;
  afterId?: number;
  onTurnEnd?: (streamEventId: number) => void;
}

interface StoreBackedRelayDeps {
  storePath?: string;
  streamDb?: GatewayStreamDb;
  doorbell?: StreamStoreDoorbell;
  streamHeartbeatMs?: number;
  streamAfterId?: number;
  fallbackAfterCursor?: TurnCursor;
  fallbackClient?: Client;
  fallbackPollMs?: number;
  daemonPushConnector?: DaemonPushConnector;
  fanout?: Pick<SessionFanoutHub, "subscribe">;
}

export interface RawStreamChunk {
  id: number;
  sessionId: string;
  chunkBase64: string;
  encoding: "base64";
}

interface RawStreamDeps {
  storePath?: string;
  doorbell?: StreamStoreDoorbell;
  clientFactory?: (storePath: string) => Client | Promise<Client>;
  fanout?: Pick<SessionFanoutHub, "subscribe">;
  heartbeatMs?: number;
  afterId?: number;
}

interface TailState {
  client?: Client;
  epoch?: string;
  cursor: number;
  openedOnce: boolean;
}

function cleanEnv(value: string | undefined): string | undefined {
  const trimmed = value?.trim();
  return trimmed ? trimmed : undefined;
}

function expandTilde(path: string): string {
  if (path === "~") return homedir();
  if (path.startsWith("~/")) return join(homedir(), path.slice(2));
  return path;
}

function stripFilePrefix(path: string): string {
  if (!path.startsWith("file:")) return path;
  const raw = path.slice("file:".length);
  return raw.startsWith("///") ? `/${raw.slice(3)}` : raw;
}

/** Resolve the gateway-owned disposable `stream.db` path. */
export function resolveStreamStorePath(env: NodeJS.ProcessEnv = process.env): string {
  const explicit = cleanEnv(env.NEXUS_STREAM_DB_PATH);
  if (explicit) return expandTilde(stripFilePrefix(explicit));
  const nexusHome = cleanEnv(env.NEXUS_HOME);
  if (nexusHome) return resolveGatewayStreamDbPath(nexusHome);
  return resolveGatewayStreamDbPath(join(homedir(), ".nexus"));
}

export async function streamStoreFileExists(storePath = resolveStreamStorePath()): Promise<boolean> {
  try {
    const stats = await stat(storePath);
    return stats.isFile();
  } catch {
    return false;
  }
}

function fileUrl(path: string): string {
  return `file:${path}`;
}

function cell(row: Row, key: string): unknown {
  return (row as Record<string, unknown>)[key];
}

function asNumber(value: unknown): number {
  if (typeof value === "number") return value;
  const parsed = Number(value ?? 0);
  return Number.isFinite(parsed) ? parsed : 0;
}

function asString(value: unknown): string {
  if (typeof value === "string") return value;
  if (value === null || value === undefined) return "";
  return String(value);
}

function parseJson(value: string): unknown {
  if (!value) return {};
  try {
    return JSON.parse(value) as unknown;
  } catch {
    return {};
  }
}

function rawToBase64(value: unknown): string {
  if (value instanceof Uint8Array) return Buffer.from(value).toString("base64");
  if (value instanceof ArrayBuffer) return Buffer.from(value).toString("base64");
  if (ArrayBuffer.isView(value)) {
    return Buffer.from(value.buffer, value.byteOffset, value.byteLength).toString("base64");
  }
  if (Object.prototype.toString.call(value) === "[object ArrayBuffer]") {
    return Buffer.from(value as ArrayBuffer).toString("base64");
  }
  return Buffer.from(asString(value)).toString("base64");
}

function filenameString(filename: string | Buffer | null): string | null {
  if (typeof filename === "string") return filename;
  if (filename instanceof Buffer) return filename.toString();
  return null;
}

function isStreamStoreDoorbellFile(filename: string | null, storePath: string): boolean {
  if (!filename) return true;
  const base = basename(storePath);
  return filename === base || filename === `${base}-wal`;
}

/** A Level-2 directory doorbell: fs.watch on the store directory, debounced. */
export function createStreamStoreDoorbell(
  storePath = resolveStreamStorePath(),
  deps: DoorbellDeps = {},
): StreamStoreDoorbell {
  const listeners = new Set<() => void>();
  const watchFactory = deps.watch ?? ((path, listener) => watch(path, listener));
  const debounceMs = deps.debounceMs ?? 5;
  let closed = false;
  let timer: ReturnType<typeof setTimeout> | undefined;
  let watcher: FSWatcherLike | undefined;

  const notify = (): void => {
    if (closed) return;
    for (const listener of [...listeners]) listener();
  };
  const schedule = (): void => {
    if (closed) return;
    if (timer) clearTimeout(timer);
    timer = setTimeout(() => {
      timer = undefined;
      notify();
    }, debounceMs);
  };

  try {
    watcher = watchFactory(dirname(storePath), (_event, filename) => {
      if (isStreamStoreDoorbellFile(filenameString(filename), storePath)) schedule();
    });
  } catch {
    watcher = undefined;
  }

  return {
    subscribe(listener) {
      listeners.add(listener);
      return () => {
        listeners.delete(listener);
      };
    },
    close() {
      closed = true;
      listeners.clear();
      if (timer) clearTimeout(timer);
      watcher?.close();
    },
  };
}

const sharedDoorbells = new Map<string, StreamStoreDoorbell>();

function sharedDoorbell(storePath: string): StreamStoreDoorbell {
  const key = dirname(storePath);
  const existing = sharedDoorbells.get(key);
  if (existing) return existing;
  const created = createStreamStoreDoorbell(storePath);
  sharedDoorbells.set(key, created);
  return created;
}

async function storeEpoch(storePath: string): Promise<string | null> {
  try {
    const stats = await stat(storePath);
    if (!stats.isFile()) return null;
    return `${stats.dev}:${stats.ino}`;
  } catch {
    return null;
  }
}

async function createReadClient(storePath: string): Promise<Client> {
  const { createClient } = await import("@libsql/client");
  return createClient({ url: fileUrl(storePath) });
}

function releaseTailClient(state: TailState): void {
  state.client?.close();
  state.client = undefined;
}

function resetTailClient(state: TailState): void {
  releaseTailClient(state);
  state.epoch = undefined;
}

async function ensureClient(
  state: TailState,
  storePath: string,
  firstCursor: number,
  clientFactory: (storePath: string) => Client | Promise<Client> = createReadClient,
  epochFactory: (storePath: string) => Promise<string | null> = storeEpoch,
): Promise<Client | null> {
  const epoch = await epochFactory(storePath);
  if (!epoch) {
    resetTailClient(state);
    return null;
  }
  if (state.epoch !== epoch) {
    releaseTailClient(state);
    state.cursor = state.openedOnce ? 0 : firstCursor;
    state.epoch = epoch;
    state.openedOnce = true;
  }
  state.client ??= await clientFactory(storePath);
  return state.client;
}

function streamRowToEvent(row: Row): { event: WsEvent; id: number; kind: string } {
  const id = asNumber(cell(row, "id"));
  const sessionId = asString(cell(row, "session_id"));
  const kind = asString(cell(row, "kind"));
  const createdAt = asNumber(cell(row, "created_at"));
  const data = parseJson(asString(cell(row, "data")));
  // Stamp the store row id into the payload so downstream mapping (and the live
  // run-id derivation in agentSession) can key on the same id the materializer uses.
  if (data && typeof data === "object" && !Array.isArray(data)) {
    const obj = data as Record<string, unknown>;
    obj.streamEventId = id;
    if (createdAt > 0 && obj.createdAt === undefined && obj.created_at === undefined) {
      obj.createdAt = Math.floor(createdAt);
    }
  }
  return {
    id,
    kind,
    event: { type: "agent.update", sessionId, kind, data } as WsEvent,
  };
}

/**
 * Snapshot-backed repair relay over Gateway-owned `stream.db` (`GatewayStreamDb`).
 * Replays the latest coalesced session snapshot on gap recovery without polling retired
 * `stream_events` SQLite tables.
 */
export function createStreamStoreRelay(
  sessionId: string,
  deps: StreamStoreRelayDeps & { streamDb?: GatewayStreamDb } = {},
): RelayFactory {
  return (opts) => {
    let closed = false;
    let paused = false;
    let completedSeq = deps.afterId ?? 0;
    let inFlightSeq: number | null = null;
    let inFlightEvents: WsEvent[] = [];
    let nextEventIndex = 0;

    const loadNextSnapshot = (): boolean => {
      let opened: GatewayStreamDb | undefined;
      try {
        const db = deps.streamDb ?? (() => {
          const path = deps.storePath ?? resolveStreamStorePath();
          if (!existsSync(path)) return undefined;
          opened = new GatewayStreamDb({ dbPath: path });
          return opened;
        })();
        const snapshot = db?.getLatestSnapshot(sessionId);
        if (!snapshot || snapshot.lastSeq <= completedSeq) return false;
        const parsed = parseJson(snapshot.snapshotJson) as Record<string, unknown> | null;
        const wsEvents: WsEvent[] = Array.isArray(parsed?.wsEvents)
          ? (parsed!.wsEvents as WsEvent[])
          : typeof parsed?.text === "string" && parsed.text.length > 0
            ? [
                {
                  type: "agent.update",
                  sessionId,
                  kind: "text",
                  data: { text: parsed.text, streamEventId: snapshot.lastSeq },
                } as WsEvent,
                {
                  type: "agent.update",
                  sessionId,
                  kind: "turn_end",
                  data: { streamEventId: snapshot.lastSeq },
                } as WsEvent,
              ]
            : [];
        if (wsEvents.length === 0) {
          completedSeq = Math.max(completedSeq, snapshot.lastSeq);
          return false;
        }
        inFlightSeq = snapshot.lastSeq;
        inFlightEvents = wsEvents;
        nextEventIndex = 0;
        return true;
      } catch {
        // Disposable stream.db absence/unavailability degrades cleanly to live push.
        return false;
      } finally {
        opened?.close();
      }
    };

    const replaySnapshotOnce = (): void => {
      if (closed || paused) return;
      if (inFlightSeq === null && !loadNextSnapshot()) return;
      while (inFlightSeq !== null && nextEventIndex < inFlightEvents.length) {
        if (closed || paused) return;
        const ev = inFlightEvents[nextEventIndex]!;
        if (opts.onEvent(ev) === false) {
          paused = true;
          return;
        }
        nextEventIndex += 1;
        if (ev.type === "agent.update" && ev.kind === "turn_end") {
          deps.onTurnEnd?.(inFlightSeq);
        }
      }
      if (inFlightSeq !== null && nextEventIndex >= inFlightEvents.length) {
        completedSeq = Math.max(completedSeq, inFlightSeq);
        inFlightSeq = null;
        inFlightEvents = [];
        nextEventIndex = 0;
      }
    };

    replaySnapshotOnce();
    return {
      ready: Promise.resolve(),
      pause() {
        paused = true;
      },
      resume() {
        if (closed) return;
        paused = false;
        replaySnapshotOnce();
      },
      close() {
        closed = true;
      },
    };
  };
}

/**
 * Prefer live lane-1 streaming and keep the materialized turn relay as fallback-only.
 * A streamed `turn_end` suppresses the finalized materialized turn with the same stream id range.
 */
export function createStoreBackedAgentSessionRelay(
  sessionId: string,
  deps: StoreBackedRelayDeps = {},
): RelayFactory {
  let streamedDoneThroughId = 0;
  let lastDeliveredId = deps.streamAfterId ?? 0;
  const buildStreamRepairRelay = (): RelayFactory =>
    createStreamStoreRelay(sessionId, {
      storePath: deps.storePath,
      streamDb: deps.streamDb,
      doorbell: deps.doorbell,
      heartbeatMs: deps.streamHeartbeatMs,
      afterId: lastDeliveredId,
    });
  const daemonPushConnector = deps.daemonPushConnector ?? sharedDaemonPushConnector;
  const daemonPushRelay = daemonPushConnector
    ? createDaemonPushAgentSessionRelay(sessionId, {
        connector: daemonPushConnector,
        afterId: deps.streamAfterId,
      })
    : undefined;
  let fallbackCursor = deps.fallbackAfterCursor ?? { finalizedAt: 0, rowid: 0 };
  const createFallbackRelay = (): RelayFactory =>
    createMaterializedTurnRelay(sessionId, {
      client: deps.fallbackClient,
      streamDb: deps.streamDb,
      storePath: deps.storePath,
      // Primary `daemonPushRelay` is already subscribed on this session — never attach a duplicate relay.
      includeLivePush: false,
      pollMs: deps.fallbackPollMs ?? DEFAULT_HEARTBEAT_MS,
      afterCursor: fallbackCursor,
      shouldSkipTurn: (turn) =>
        turn.lastStreamEventId > 0 && turn.lastStreamEventId <= streamedDoneThroughId,
      onTurnEmitted: (cursor) => {
        fallbackCursor = cursor;
      },
    });

  return (relayOpts) => {
    let closed = false;
    let silenceTimer: ReturnType<typeof setTimeout> | undefined;
    let fallback: ReturnType<RelayFactory> | undefined;
    let storeRepair: ReturnType<RelayFactory> | undefined;

    const stopFallback = (): void => {
      fallback?.close();
      fallback = undefined;
    };
    const stopStoreRepair = (): void => {
      storeRepair?.close();
      storeRepair = undefined;
    };
    const startFallback = (): void => {
      if (closed || fallback) return;
      fallback = createFallbackRelay()(relayOpts);
      void fallback.ready;
    };
    const armSilenceFallback = (): void => {
      if (closed) return;
      if (silenceTimer) clearTimeout(silenceTimer);
      silenceTimer = setTimeout(startFallback, deps.fallbackPollMs ?? DEFAULT_HEARTBEAT_MS);
    };
    const handleLiveEvent = (event: WsEvent, opts?: { fromFanout?: boolean }): boolean => {
      // Both live transports stamp the durable stream row id into `data`. Advance the completed
      // cursor here, after the daemon-push/store choice, so the materialized silence fallback
      // cannot replay a turn that already closed over either live lane.
      const accepted = relayOpts.onEvent(event);
      if (accepted === false) return false;
      if (!opts?.fromFanout) {
        // Non-canonical direct connector path (without SessionFanoutHub): recordAgentSessionLiveEventSnapshot
        // deduplicates strictly by (sessionId, daemonEpoch, seq) so multiple viewers never double-append.
        recordAgentSessionLiveEventSnapshot(sessionId, event, {
          streamDb: deps.streamDb,
          storePath: deps.storePath,
        });
      }
      if (event.type === "agent.update") {
        const data = event.data as Record<string, unknown> | undefined;
        const rawId = data?.streamEventId ?? data?.stream_event_id;
        const id = typeof rawId === "number" ? rawId : Number(rawId);
        if (Number.isFinite(id) && id > 0) {
          lastDeliveredId = Math.max(lastDeliveredId, id);
          if (event.kind === "turn_end") {
            streamedDoneThroughId = Math.max(streamedDoneThroughId, id);
          }
        }
      }
      stopFallback();
      armSilenceFallback();
      return true;
    };
    const startStoreRepair = (): void => {
      if (closed || storeRepair) return;
      // Construct repair relay from the latest delivered live cursor (not initial streamAfterId)
      // so live -> gap without resubscribe never replays already-delivered turns.
      storeRepair = buildStreamRepairRelay()({
        ...relayOpts,
        onEvent: (event) => handleLiveEvent(event, { fromFanout: true }),
      });
      void storeRepair.ready;
    };

    let stream: ReturnType<RelayFactory> | undefined;
    if (deps.fanout) {
      const sub = deps.fanout.subscribe(sessionId, {
        view: "nexus",
        ...(deps.streamAfterId !== undefined && deps.streamAfterId > 0
          ? { legacyAfterId: String(deps.streamAfterId) }
          : {}),
        onFrame(frame: SessionFanoutFrame) {
          if (closed) return false;
          if (frame.lane === "gap") {
            startStoreRepair();
            return true;
          }
          if (frame.lane !== "agent") return true;
          stopStoreRepair();
          return handleLiveEvent(frame.event, { fromFanout: true });
        },
        onError() {
          startStoreRepair();
        },
      });
      stream = {
        ready: sub.ready.catch(() => {
          startStoreRepair();
        }),
        close: () => sub.close(),
      };
    } else {
      const streamOpts = {
        ...relayOpts,
        onEvent(event: WsEvent) {
          stopStoreRepair();
          return handleLiveEvent(event);
        },
        onGap() {
          startStoreRepair();
        },
      };
      stream = daemonPushRelay ? daemonPushRelay(streamOpts) : buildStreamRepairRelay()(streamOpts);
    }
    armSilenceFallback();

    return {
      ready: stream.ready,
      pause() {
        stream?.pause?.();
        storeRepair?.pause?.();
        fallback?.pause?.();
      },
      resume() {
        stream?.resume?.();
        storeRepair?.resume?.();
        fallback?.resume?.();
      },
      close() {
        closed = true;
        if (silenceTimer) clearTimeout(silenceTimer);
        stream?.close();
        stopStoreRepair();
        stopFallback();
      },
    };
  };
}

function rawRowToChunk(row: Row): RawStreamChunk {
  return {
    id: asNumber(cell(row, "id")),
    sessionId: asString(cell(row, "session_id")),
    chunkBase64: rawToBase64(cell(row, "chunk")),
    encoding: "base64",
  };
}

function encodeRawSse(chunk: RawStreamChunk): string {
  return `id: ${chunk.id}\nevent: raw\ndata: ${JSON.stringify(chunk)}\n\n`;
}

/**
 * Live event-driven raw terminal SSE adapter backed by `sessionFanout` (terminal lane).
 * Replaces the retired SQLite `stream_raw` poller with zero wholesale raw chunk persistence.
 */
export function observeRawStream(
  sessionId: string,
  deps: RawStreamDeps = {},
): ReadableStream<Uint8Array> {
  const fanout = deps.fanout ?? sessionFanout;
  const textEncoder = new TextEncoder();
  let lastId = Number.isFinite(deps.afterId) && (deps.afterId ?? 0) > 0 ? Math.floor(deps.afterId!) : 0;
  let closed = false;
  let cleanup = (): void => {};

  return new ReadableStream<Uint8Array>({
    start(controller) {
      const sub = fanout.subscribe(sessionId, {
        view: "terminal",
        ...(lastId > 0 ? { legacyAfterId: String(lastId) } : {}),
        onFrame(frame: SessionFanoutFrame) {
          if (closed) return false;
          if (frame.lane === "terminal") {
            if (frame.id <= lastId) return true;
            lastId = frame.id;
            const chunk: RawStreamChunk = {
              id: frame.id,
              sessionId,
              chunkBase64: frame.chunkBase64,
              encoding: frame.encoding,
            };
            controller.enqueue(textEncoder.encode(encodeRawSse(chunk)));
            return true;
          }
          if (frame.lane === "gap") {
            controller.enqueue(
              textEncoder.encode(
                `event: gap\ndata: ${JSON.stringify({
                  id: frame.id,
                  sessionId,
                  epoch: frame.epoch,
                  reason: frame.reason,
                })}\n\n`,
              ),
            );
            return true;
          }
          return true;
        },
        onError(error: unknown) {
          if (closed) return;
          controller.enqueue(
            textEncoder.encode(`event: error\ndata: ${JSON.stringify(String(error))}\n\n`),
          );
        },
      });
      cleanup = () => {
        if (closed) return;
        closed = true;
        sub.close();
      };
    },
    cancel() {
      cleanup();
    },
  });
}
