import { useCallback, useEffect, useRef, useState } from "react";

import { gatewayFetch } from "@app/gatewayClient";
import type { Ack, SendTarget } from "@shared/types";

import { gatewayError, parseQualifiedName } from "./remoteMember";
import type { PaneMessage, SystemItem, SystemRow } from "./types";

export interface GatewayHistoryRow {
  messageId: string;
  from: string;
  fromAgentId?: string;
  /** Set by the Gateway on the caller's own messages: the only mark for "mine". */
  fromSelf?: boolean;
  fromKind?: string;
  /** Sent by headless auto-reply. */
  autoReply?: boolean;
  when?: number;
  body: string;
  cursor?: { createdAt: number; rowid: number; opaque?: string };
}

export interface GatewayHistoryCursor {
  after: string;
  waitMs: number;
  signal?: AbortSignal;
}

export type GatewayHistoryLoader = (
  conversationId: string,
  cursor?: GatewayHistoryCursor,
) => Promise<GatewayHistoryRow[]>;

export type GatewayMessagePoster = (
  target: SendTarget,
  text: string,
  clientMessageId: string,
  mention?: string[],
) => Promise<Ack>;

export interface UseGatewayMessageHistoryOptions {
  conversationId: string;
  target: SendTarget;
  you?: { who: string; glyph: string };
  loadHistory?: GatewayHistoryLoader;
  postMessage?: GatewayMessagePoster;
}

const PAGE_SIZE = 100;
const LONG_POLL_MS = 30_000;
const RETRY_MS = 1_000;

/** The sole browser history edge for ordinary thread and DM conversations. */
export function historyPath(
  conversationId: string,
  cursor?: { after?: string; waitMs?: number },
): string {
  const params = new URLSearchParams({ limit: String(PAGE_SIZE) });
  if (cursor?.after) params.set("after", cursor.after);
  if (cursor?.waitMs) params.set("waitMs", String(Math.min(LONG_POLL_MS, cursor.waitMs)));
  const dm = conversationId.startsWith("dm:") ? conversationId.slice(3) : undefined;
  const resource = dm
    ? `/api/v1/dms/${encodeURIComponent(dm)}/history`
    : `/api/v1/threads/${encodeURIComponent(conversationId)}/history`;
  return `${resource}?${params.toString()}`;
}

/** A whole delivered envelope: opening tag first, closing tag last. A quoted tag in prose is not one. */
const BATCH_ENVELOPE = /^\s*<nexus-batch(?:\s[^>]*)?>[\s\S]*<\/nexus-batch>\s*$/;
// Every `<nexus>` entry, bare ones included: a bare entry has no sender, so the envelope stays text.
const BATCH_ITEM = /<nexus(?:\s+([^>]*))?>([\s\S]*?)<\/nexus>/g;
const ATTR = /([a-z_]+)="([^"]*)"/g;

/**
 * Parse a raw `<nexus-batch …>` envelope (the daemon's drained-delivery wrapper) into its
 * messages, each under its real sender. Returns `null` when `body` is not a batch envelope.
 */
export function parseNexusBatch(body: string): SystemItem[] | null {
  if (!BATCH_ENVELOPE.test(body)) return null;
  const items: SystemItem[] = [];
  for (const match of body.matchAll(BATCH_ITEM)) {
    const attrs: Record<string, string> = {};
    for (const [, key, value] of (match[1] ?? "").matchAll(ATTR)) attrs[key!] = value!;
    const who = attrs.from?.trim();
    // One rule: if any entry has no sender, nothing in the envelope is a delivered message and the
    // whole envelope stays ordinary text (so a bare entry is never dropped).
    if (!who) return null;
    const where = attrs.thread ? `#${attrs.thread}` : attrs.topic ? `topic ${attrs.topic}` : undefined;
    items.push({
      who,
      glyph: (who.trim()[0] ?? "?").toUpperCase(),
      body: match[2]!.trim(),
      ...(where ? { where } : {}),
    });
  }
  // Only an envelope that attributes at least one message to a sender becomes a batch row.
  return items.length > 0 ? items : null;
}

const FAILURE_SENDER = /delivery[._-]?fail/i;
const HUMAN_TURN_ORIGINS = new Set(["prompt", "user", "human", "operator", "typed"]);

export type RowOriginMarks = {
  turnOrigin?: string | null;
  isMeta?: boolean | null;
  wakeupSource?: string | null;
};

function hasNonHumanOriginMarks(row: RowOriginMarks): boolean {
  if (row.isMeta === true) return true;
  if (typeof row.wakeupSource === "string" && row.wakeupSource.trim().length > 0) return true;
  if (typeof row.turnOrigin === "string") {
    const normalized = row.turnOrigin.trim().toLowerCase();
    if (normalized.length > 0 && !HUMAN_TURN_ORIGINS.has(normalized)) return true;
  }
  return false;
}

/**
 * The system row for a message, if it is one: a delivered `<nexus-batch>` envelope (whoever
 * recorded it), a Gateway notification, or a row marked by Claude as non-operator (`turnOrigin`,
 * `isMeta`, `wakeupSource`). Shared by Message Post history and the agent-session stream so both
 * lanes render the same row.
 */
export function systemRowFor(
  row: Pick<GatewayHistoryRow, "from" | "fromKind" | "body"> & RowOriginMarks,
): SystemRow | undefined {
  const batch = parseNexusBatch(row.body);
  if (batch) {
    const n = batch.length;
    return {
      kind: "batch",
      label: n === 1 ? "1 message delivered together" : `${n} messages delivered together`,
      items: batch,
    };
  }
  if (hasNonHumanOriginMarks(row)) {
    const sender =
      (typeof row.wakeupSource === "string" && row.wakeupSource.trim()) ||
      (typeof row.turnOrigin === "string" && row.turnOrigin.trim()) ||
      row.from ||
      "system";
    const firstLine = row.body.split("\n").find((line) => line.trim())?.trim() ?? row.body;
    return {
      kind: "notification",
      label: `${sender} · ${firstLine}`,
      items: [{ who: sender, glyph: (sender.trim()[0] ?? "?").toUpperCase(), body: row.body }],
    };
  }
  if (row.fromKind !== "notification" && row.fromKind !== "system") return undefined;
  const alert = FAILURE_SENDER.test(row.from);
  const firstLine = row.body.split("\n").find((line) => line.trim())?.trim() ?? row.body;
  return {
    kind: "notification",
    label: alert ? firstLine : `${row.from} · ${firstLine}`,
    items: [{ who: row.from, glyph: (row.from.trim()[0] ?? "?").toUpperCase(), body: row.body }],
    ...(alert ? { alert: true } : {}),
  };
}

export function historyRowsToPaneMessages(
  rows: GatewayHistoryRow[],
  you?: { who: string; glyph: string },
): PaneMessage[] {
  return rows.map((row) => {
    const system = systemRowFor(row);
    // A notification or a delivered batch is never the operator's own message, whatever its
    // `from` or `fromSelf` says (T-1205). Otherwise `fromSelf` marks "mine"; the name match is
    // the fallback for Gateways that do not send `fromSelf` yet.
    // A supplied `fromSelf` decides; without it, the name fallback applies only to a human sender
    // (an agent that shares the operator's display name is never "you").
    const nameFallback =
      row.fromSelf === undefined &&
      (row.fromKind === undefined || row.fromKind === "human") &&
      !!you &&
      row.from.toLowerCase() === you.who.toLowerCase();
    const isYou = !system && (row.fromSelf === true || nameFallback);
    const node = isYou ? undefined : parseQualifiedName(row.from)?.node;
    return {
      id: row.messageId,
      who: isYou && you ? you.who : row.from,
      glyph: isYou && you ? you.glyph : row.from.charAt(0).toUpperCase() || "?",
      chip: system ? "notification" : isYou ? "you" : row.fromKind === "human" ? "human" : "agent",
      ...(isYou ? { isYou: true } : {}),
      ...(node ? { node } : {}),
      ...(system ? { system } : {}),
      ...(row.autoReply ? { autoReply: true } : {}),
      time: row.when ? new Date(row.when).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" }) : undefined,
      ...(row.cursor ? { messageCursor: row.cursor } : {}),
      blocks: system ? [] : [{ b: "p", runs: [{ t: "text", v: row.body }] }],
    } satisfies PaneMessage;
  });
}

export function mergeHistoryMessages(
  canonical: PaneMessage[],
  current: PaneMessage[],
): PaneMessage[] {
  const canonicalIds = new Set(canonical.map((row) => row.id));
  return [...current.filter((row) => !canonicalIds.has(row.id)), ...canonical];
}

/**
 * Settle an optimistic row once its send is acknowledged. When the committed row already
 * arrived through history (a fast remote DM can commit and wake the long-poll before the
 * POST returns), the optimistic copy is dropped; otherwise it takes the committed id.
 */
export function reconcileOptimistic(
  rows: PaneMessage[],
  clientMessageId: string,
  messageId: string,
): PaneMessage[] {
  const committed = rows.some((row) => row.id === messageId && row.id !== clientMessageId);
  return committed
    ? rows.filter((row) => row.id !== clientMessageId)
    : rows.map((row) => (row.id === clientMessageId ? { ...row, id: messageId } : row));
}

async function defaultLoadHistory(
  conversationId: string,
  cursor?: GatewayHistoryCursor,
): Promise<GatewayHistoryRow[]> {
  const response = await gatewayFetch(historyPath(conversationId, cursor), {
    signal: cursor?.signal,
  });
  if (!response.ok) throw new Error(`Gateway history failed (${response.status})`);
  return response.json() as Promise<GatewayHistoryRow[]>;
}

async function defaultPostMessage(
  target: SendTarget,
  text: string,
  clientMessageId: string,
  mention: string[] = [],
): Promise<Ack> {
  const response = await gatewayFetch("/api/v1/messages", {
    method: "POST",
    headers: {
      "content-type": "application/json",
      "idempotency-key": clientMessageId,
    },
    body: JSON.stringify({ to: target, body: text, mention, idempotencyKey: clientMessageId }),
  });
  if (!response.ok) {
    // Surface the Gateway's reason (e.g. 503 "peer node box2 is unreachable; message not
    // delivered") instead of a bare status.
    throw await gatewayError(response, `Gateway message send failed (${response.status})`);
  }
  return response.json() as Promise<Ack>;
}

function latestCursor(rows: GatewayHistoryRow[], fallback: string): string {
  for (let index = rows.length - 1; index >= 0; index -= 1) {
    const cursor = rows[index]?.cursor?.opaque;
    if (cursor) return cursor;
  }
  return fallback;
}

function abortError(error: unknown): boolean {
  return error instanceof DOMException && error.name === "AbortError";
}

/**
 * Ordinary messages use one bounded latest read followed by cancellable cursor long-polls.
 * There is deliberately no WebSocket/EventSource input in this hook.
 */
export function useGatewayMessageHistory(
  options: UseGatewayMessageHistoryOptions,
): {
  messages: PaneMessage[];
  live: boolean;
  send: (text: string, options?: { mention?: string[] }) => Promise<void>;
} {
  const {
    conversationId,
    target,
    you,
    loadHistory = defaultLoadHistory,
    postMessage = defaultPostMessage,
  } = options;
  const [messages, setMessages] = useState<PaneMessage[]>([]);
  const [live, setLive] = useState(false);
  const rowsRef = useRef<PaneMessage[]>([]);
  const sendSequence = useRef(0);

  useEffect(() => {
    const lifecycle = new AbortController();
    let request: AbortController | undefined;
    let cursor = "";
    rowsRef.current = [];
    setMessages([]);
    setLive(false);

    const apply = (rows: GatewayHistoryRow[]) => {
      cursor = latestCursor(rows, cursor || "origin");
      if (rows.length === 0) return;
      const next = mergeHistoryMessages(historyRowsToPaneMessages(rows, you), rowsRef.current);
      rowsRef.current = next;
      setMessages(next);
    };

    const loop = async () => {
      let hydrated = false;
      while (!lifecycle.signal.aborted) {
        request = new AbortController();
        const abort = () => request?.abort();
        lifecycle.signal.addEventListener("abort", abort, { once: true });
        try {
          try {
            const rows = hydrated
              ? await loadHistory(conversationId, {
                  after: cursor || "origin",
                  waitMs: LONG_POLL_MS,
                  signal: request.signal,
                })
              : await loadHistory(conversationId);
            apply(rows);
            hydrated = true;
            setLive(true);
          } catch (error) {
            if (lifecycle.signal.aborted) return;
            if (!abortError(error)) {
              setLive(false);
              await new Promise((resolve) => setTimeout(resolve, RETRY_MS));
            }
          } finally {
            lifecycle.signal.removeEventListener("abort", abort);
          }
        } finally {
          if (request?.signal.aborted) request = undefined;
        }
      }
    };

    const refreshNow = () => request?.abort();
    window.addEventListener("focus", refreshNow);
    window.addEventListener("online", refreshNow);
    void loop();

    return () => {
      lifecycle.abort();
      request?.abort();
      window.removeEventListener("focus", refreshNow);
      window.removeEventListener("online", refreshNow);
    };
  }, [conversationId, loadHistory, you?.who, you?.glyph]);

  const send = useCallback(async (text: string, options?: { mention?: string[] }) => {
    const body = text.trim();
    if (!body) return;
    const clientMessageId = `web:${Date.now()}:${++sendSequence.current}`;
    const optimistic: PaneMessage = {
      id: clientMessageId,
      who: you?.who ?? "you",
      glyph: you?.glyph ?? "Y",
      chip: "you",
      isYou: true,
      blocks: [{ b: "p", runs: [{ t: "text", v: body }] }],
    };
    rowsRef.current = [...rowsRef.current, optimistic];
    setMessages(rowsRef.current);
    let ack: Ack;
    try {
      const mention = options?.mention ?? [];
      ack = mention.length > 0
        ? await postMessage(target, body, clientMessageId, mention)
        : await postMessage(target, body, clientMessageId);
    } catch (error) {
      // Not delivered: drop the optimistic echo so the thread never shows an unsent message
      // as sent. The composer restores the text and shows the reason.
      rowsRef.current = rowsRef.current.filter((row) => row.id !== clientMessageId);
      setMessages(rowsRef.current);
      throw error;
    }
    rowsRef.current = reconcileOptimistic(rowsRef.current, clientMessageId, ack.messageId);
    setMessages(rowsRef.current);
  }, [postMessage, target, you?.glyph, you?.who]);

  return { messages, live, send };
}
