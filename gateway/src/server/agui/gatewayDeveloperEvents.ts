import type { Client } from "@libsql/client";

import { DeveloperEventKind, type DeveloperEventEnvelope } from "@shared/types";
import { getGatewayStore } from "@server/store/client";
import { gatewayChangeBus, type GatewayChangeBus } from "@server/store/changeBus";
import {
  getBoundGatewayStreamDb,
  getSharedGatewayStreamDb,
  type GatewayStreamDb,
  type StreamDeveloperEvent,
} from "@server/store/streamDb";

const THREAD_TOPIC_PREFIX = "sys.message.thread.";
const DM_TOPIC_PREFIX = "sys.dm.";
const READ_LIMIT = 200;

export interface GatewayDeveloperEventHandlers {
  onEvent(event: DeveloperEventEnvelope): boolean | void;
  onError?(error: unknown): void;
}

export interface GatewayDeveloperEventSubscription {
  ready: Promise<void>;
  pause(): void;
  resume(): void;
  close(): void;
}

export interface GatewayDeveloperEventSource {
  subscribe(
    topic: string,
    afterSeq: number,
    handlers: GatewayDeveloperEventHandlers,
  ): GatewayDeveloperEventSubscription;
  activeTopicCount(): number;
  close(): void;
}

export interface GatewayDeveloperEventSourceOptions {
  db?: () => Promise<Client>;
  streamDb?: GatewayStreamDb | (() => GatewayStreamDb | Promise<GatewayStreamDb>);
  changeBus?: GatewayChangeBus;
  onRead?: (topic: string, afterSeq: number) => void;
}

interface TopicDescriptor {
  topic: string;
  kind: "thread" | "dm";
  name: string;
  changeKey: string;
}

interface Subscriber {
  id: number;
  cursor: number;
  paused: boolean;
  closed: boolean;
  readyResolved: boolean;
  resolveReady(): void;
  handlers: GatewayDeveloperEventHandlers;
}

/**
 * Gateway-owned, post-commit developer events for durable thread and DM messages.
 *
 * SQLite remains the replay authority. The process-local change bus is only a wake-up signal,
 * so subscribing before the first read closes the read/wait race without introducing a timer.
 */
export function createGatewayDeveloperEventSource(
  options: GatewayDeveloperEventSourceOptions = {},
): GatewayDeveloperEventSource {
  const db = options.db;
  const changeBus = options.changeBus ?? gatewayChangeBus;
  const readers = new Map<string, ReturnType<typeof createReader>>();
  let subscriberSeq = 0;
  let closed = false;

  const resolveStreamDb = async (): Promise<GatewayStreamDb> => {
    if (options.streamDb) {
      return typeof options.streamDb === "function" ? await options.streamDb() : options.streamDb;
    }
    if (db) {
      const client = await db();
      const bound = getBoundGatewayStreamDb(client);
      if (bound) return bound;
    } else {
      try {
        const client = await getGatewayStore();
        const bound = getBoundGatewayStreamDb(client);
        if (bound) return bound;
      } catch {
        // Fall through to shared stream.db.
      }
    }
    return getSharedGatewayStreamDb();
  };

  function createReader(descriptor: TopicDescriptor) {
    const subscribers = new Map<number, Subscriber>();
    let reading = false;
    let scheduled = false;
    let rerun = false;
    let stopped = false;

    const requestRead = () => {
      if (stopped || subscribers.size === 0) return;
      if (reading) {
        rerun = true;
        return;
      }
      if (scheduled) return;
      scheduled = true;
      queueMicrotask(() => {
        scheduled = false;
        void read();
      });
    };

    const read = async () => {
      if (stopped || reading || subscribers.size === 0) return;
      reading = true;
      const included = [...subscribers.values()].filter((subscriber) => !subscriber.closed);
      const readable = included.filter((subscriber) => !subscriber.paused);
      try {
        if (readable.length > 0) {
          const cursor = Math.min(...readable.map((subscriber) => subscriber.cursor));
          options.onRead?.(descriptor.topic, cursor);
          const events = readEvents(await resolveStreamDb(), descriptor, cursor);
          for (const event of events) {
            for (const subscriber of included) {
              if (subscriber.closed || subscriber.paused || event.seq <= subscriber.cursor) continue;
              try {
                const accepted = subscriber.handlers.onEvent(event);
                if (accepted === false) {
                  subscriber.paused = true;
                  continue;
                }
                subscriber.cursor = event.seq;
              } catch (error) {
                subscriber.paused = true;
                subscriber.handlers.onError?.(error);
              }
            }
          }
          if (events.length === READ_LIMIT) rerun = true;
        }
      } catch (error) {
        for (const subscriber of readable) {
          subscriber.paused = true;
          subscriber.handlers.onError?.(error);
        }
      } finally {
        for (const subscriber of included) {
          if (subscriber.readyResolved) continue;
          subscriber.readyResolved = true;
          subscriber.resolveReady();
        }
        reading = false;
        if (rerun && !stopped && subscribers.size > 0) {
          rerun = false;
          requestRead();
        }
      }
    };

    const unsubscribeChangeBus = changeBus.subscribe(descriptor.changeKey, requestRead);

    return {
      add(afterSeq: number, handlers: GatewayDeveloperEventHandlers) {
        const id = ++subscriberSeq;
        let resolveReady: () => void = () => undefined;
        const ready = new Promise<void>((resolve) => {
          resolveReady = resolve;
        });
        const subscriber: Subscriber = {
          id,
          cursor: afterSeq,
          paused: false,
          closed: false,
          readyResolved: false,
          resolveReady,
          handlers,
        };
        subscribers.set(id, subscriber);
        requestRead();
        return {
          ready,
          pause() {
            subscriber.paused = true;
          },
          resume() {
            if (subscriber.closed || !subscriber.paused) return;
            subscriber.paused = false;
            requestRead();
          },
          close() {
            if (subscriber.closed) return;
            subscriber.closed = true;
            subscribers.delete(id);
            if (!subscriber.readyResolved) subscriber.resolveReady();
            if (subscribers.size === 0) {
              stopped = true;
              unsubscribeChangeBus();
              readers.delete(descriptor.topic);
            }
          },
        } satisfies GatewayDeveloperEventSubscription;
      },
      stop() {
        if (stopped) return;
        stopped = true;
        unsubscribeChangeBus();
        for (const subscriber of subscribers.values()) {
          subscriber.closed = true;
          if (!subscriber.readyResolved) subscriber.resolveReady();
        }
        subscribers.clear();
      },
    };
  }

  return {
    subscribe(topic, afterSeq, handlers) {
      if (closed) throw new Error("Gateway developer event source is closed");
      if (!Number.isInteger(afterSeq) || afterSeq < 0) {
        throw new Error("Gateway developer event cursor must be a non-negative integer");
      }
      const descriptor = describeTopic(topic);
      let reader = readers.get(topic);
      if (!reader) {
        reader = createReader(descriptor);
        readers.set(topic, reader);
      }
      return reader.add(afterSeq, handlers);
    },
    activeTopicCount() {
      return readers.size;
    },
    close() {
      if (closed) return;
      closed = true;
      for (const reader of readers.values()) reader.stop();
      readers.clear();
    },
  };
}

function describeTopic(topic: string): TopicDescriptor {
  if (topic.startsWith(THREAD_TOPIC_PREFIX) && topic.length > THREAD_TOPIC_PREFIX.length) {
    const name = topic.slice(THREAD_TOPIC_PREFIX.length);
    return { topic, kind: "thread", name, changeKey: `thread-name:${name}` };
  }
  if (topic.startsWith(DM_TOPIC_PREFIX) && topic.length > DM_TOPIC_PREFIX.length) {
    const name = topic.slice(DM_TOPIC_PREFIX.length);
    return { topic, kind: "dm", name, changeKey: `dm-name:${name}` };
  }
  throw new Error(`${topic} is not a Gateway message topic`);
}

function readEvents(
  streamDb: GatewayStreamDb,
  descriptor: TopicDescriptor,
  afterSeq: number,
): DeveloperEventEnvelope[] {
  const rows = streamDb.readDeveloperEvents(descriptor.topic, afterSeq, READ_LIMIT);
  return rows.map((row) => eventFromStreamRow(row));
}

function peerDeliveryFailureRecipientName(payload: Record<string, unknown>): string | undefined {
  if (
    payload.fromName !== "peer.delivery.failure"
    || (payload.fromAgentId !== null && payload.fromAgentId !== undefined)
    || (payload.toAgentId !== null && payload.toAgentId !== undefined)
  ) {
    return undefined;
  }
  const provenance =
    payload.provenance && typeof payload.provenance === "object" && !Array.isArray(payload.provenance)
      ? (payload.provenance as Record<string, unknown>)
      : null;
  if (provenance?.kind !== "notification" || provenance?.locality !== "trusted") return undefined;
  const metadata =
    payload.metadata && typeof payload.metadata === "object" && !Array.isArray(payload.metadata)
      ? (payload.metadata as Record<string, unknown>)
      : null;
  const failure = metadata?.peerDeliveryFailure as Record<string, unknown> | undefined;
  const name = failure?.failedRecipientName;
  return typeof name === "string" && name.trim().length > 0 ? name.trim() : undefined;
}

/**
 * Record metadata-only developer event envelopes into Gateway-owned `stream.db`
 * (`stream_developer_events`) with strictly monotonic `seq` numbers.
 * Never persists message bodies and never queries `core_shared_thread_messages_v1`.
 */
export function recordDeveloperMessageEvents(
  streamDb: GatewayStreamDb,
  payload: Record<string, unknown>,
  occurredAt: number,
): void {
  const scope = typeof payload.scope === "string" ? payload.scope : "";
  const messageId = typeof payload.messageId === "string" ? payload.messageId : "";
  if (!messageId) return;
  const ts = typeof payload.createdAt === "number" && Number.isSafeInteger(payload.createdAt) && payload.createdAt >= 0
    ? payload.createdAt
    : Math.max(0, Math.floor(occurredAt));
  const recordedAt = Math.max(0, Math.floor(occurredAt));
  const fromName = typeof payload.fromName === "string" && payload.fromName.length > 0
    ? payload.fromName
    : null;
  const toName = typeof payload.toName === "string" && payload.toName.length > 0
    ? payload.toName
    : null;
  const threadId = typeof payload.threadId === "string" && payload.threadId.length > 0
    ? payload.threadId
    : null;

  if (scope === "thread") {
    const names = new Set<string>();
    if (toName) names.add(toName);
    if (threadId) names.add(threadId);
    for (const name of names) {
      streamDb.appendDeveloperEvent({
        topic: `${THREAD_TOPIC_PREFIX}${name}`,
        kind: "thread",
        targetName: name,
        fromName,
        messageId,
        ts,
        recordedAt,
      });
    }
    return;
  }

  if (scope === "dm") {
    const failureRecipient = peerDeliveryFailureRecipientName(payload);
    if (failureRecipient && toName) {
      streamDb.appendDeveloperEvent({
        topic: `${DM_TOPIC_PREFIX}${toName}`,
        kind: "dm",
        targetName: failureRecipient,
        fromName: null,
        messageId,
        ts,
        recordedAt,
      });
      return;
    }
    const participants = new Set<string>();
    if (toName) participants.add(toName);
    if (fromName) participants.add(fromName);
    for (const participant of participants) {
      streamDb.appendDeveloperEvent({
        topic: `${DM_TOPIC_PREFIX}${participant}`,
        kind: "dm",
        targetName: participant,
        fromName,
        messageId,
        ts,
        recordedAt,
      });
    }
  }
}

function eventFromStreamRow(row: StreamDeveloperEvent): DeveloperEventEnvelope {
  return {
    kind: DeveloperEventKind.Message,
    topic: row.topic,
    seq: row.seq,
    ts: row.ts,
    ...(row.kind === "thread" ? { thread: row.targetName } : { dm: row.targetName }),
    ...(row.fromName ? { from: row.fromName } : {}),
    messageId: row.messageId,
  };
}
