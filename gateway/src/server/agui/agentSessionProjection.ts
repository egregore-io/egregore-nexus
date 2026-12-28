// Materialized `/agent` session history for the AG-UI observe endpoint.
//
// The daemon writes raw token/activity frames to `stream_events` and folds finalized turns into
// `agent_session_turns` + `agent_session_messages`. This module hydrates a bounded finalized
// history from that compact projection, then lets the raw stream relay tail only rows after the
// last finalized turn. That keeps refresh/reconnect from replaying the entire raw token log.
import { existsSync } from "node:fs";
import { homedir } from "node:os";
import { join } from "node:path";
import { EventType, type BaseEvent } from "@ag-ui/client";
import type { Client, Row } from "@libsql/client";

import type { AgentUpdateEvent, AguiBracket } from "@server/agui/mapAgentUpdate";
import {
  createDaemonPushAgentSessionRelay,
  sharedDaemonPushConnector,
  type DaemonPushConnector,
} from "@server/agui/daemonPushRelay.mjs";
import {
  GatewayStreamDb,
  getSharedGatewayStreamDb,
  resolveGatewayStreamDbPath,
  type StreamLiveSnapshot,
} from "@server/store/streamDb";
import type { WsEvent } from "@shared/types";
import {
  acpToAguiEvents,
  closeRun,
  newBracket,
  withMaterializedBlock,
  withMaterializedTurn,
} from "@server/agui/mapAgentUpdate";
import {
  agentSessionThreadId,
  extractTurnEndError,
  runError,
  runFinished,
  runStarted,
  type TurnEndError,
} from "@server/agui/_sseCore";
import type { RelayFactory } from "@server/agui/run";

const DEFAULT_HISTORY_TURNS = 100;

interface MaterializedRow {
  id: string;
  sessionId: string;
  turnId: string;
  ordinal: number;
  role: string;
  author?: string;
  contentJson: string;
  firstStreamEventId: number;
  createdAt?: number;
  turnFirstStreamEventId?: number;
  turnLastStreamEventId?: number;
}

interface MaterializedBlock {
  type?: unknown;
  text?: unknown;
  id?: unknown;
  itemId?: unknown;
  item_id?: unknown;
  createdAt?: unknown;
  created_at?: unknown;
  source?: unknown;
  name?: unknown;
  kind?: unknown;
  title?: unknown;
  harness?: unknown;
  runtimeId?: unknown;
  runtime_id?: unknown;
  status?: unknown;
  tool?: unknown;
  input?: unknown;
  argsJson?: unknown;
  output?: unknown;
  entries?: unknown;
  clientMessageId?: unknown;
  client_message_id?: unknown;
  parentUuid?: unknown;
  outcome?: unknown;
  reason?: unknown;
  code?: unknown;
  message?: unknown;
  streamEventId?: unknown;
  stream_event_id?: unknown;
}

interface MaterializedMetadataRecord {
  status?: unknown;
  resolution?: unknown;
  candidateOrigins?: unknown;
  streamEventId?: unknown;
  stream_event_id?: unknown;
}

interface MaterializedContent {
  blocks?: unknown[];
  metadata?: {
    records?: unknown[];
  };
}

export interface AgentSessionSnapshot {
  /** AG-UI frames for the bounded finalized history. */
  events: BaseEvent[];
  /** Raw `stream_events.id` cursor the live relay should start after. */
  tailAfterId: number;
  /** Finalize-order cursor (`finalized_at`, `rowid`) the materialized-turn relay starts after. */
  tailCursor: TurnCursor;
}

/** Compound finalize-order cursor: `finalized_at` with `rowid` as the tiebreak. */
export interface TurnCursor {
  finalizedAt: number;
  rowid: number;
}

/** Metadata for one finalized materialized turn before its rows are replayed. */
export interface MaterializedTurnInfo {
  id: string;
  finalizedAt: number;
  rowid: number;
  firstStreamEventId: number;
  lastStreamEventId: number;
}

function cell(row: Row, key: string): unknown {
  return (row as Record<string, unknown>)[key];
}

function asString(value: unknown): string {
  if (typeof value === "string") return value;
  if (value === null || value === undefined) return "";
  return String(value);
}

function asNumber(value: unknown): number {
  if (typeof value === "number") return value;
  const parsed = Number(value ?? 0);
  return Number.isFinite(parsed) ? parsed : 0;
}

function parseContent(json: string): MaterializedContent {
  try {
    const value = JSON.parse(json) as unknown;
    return typeof value === "object" && value !== null
      ? (value as MaterializedContent)
      : {};
  } catch {
    return {};
  }
}

function blockObject(value: unknown): MaterializedBlock | null {
  return typeof value === "object" && value !== null
    ? (value as MaterializedBlock)
    : null;
}

function recordObject(value: unknown): MaterializedMetadataRecord | null {
  return typeof value === "object" && value !== null
    ? (value as MaterializedMetadataRecord)
    : null;
}

function eventsForMetadataRecord(
  row: MaterializedRow,
  record: MaterializedMetadataRecord,
): AgentUpdateEvent[] {
  if (row.role === "user") return [];
  if (asString(record.status) !== "unresolved_text_pairing") return [];
  const data: Record<string, unknown> = { status: "unresolved_text_pairing" };
  const resolution = asString(record.resolution);
  if (resolution) data.resolution = resolution;
  if (Array.isArray(record.candidateOrigins)) {
    data.candidateOrigins = record.candidateOrigins;
  }
  const rawStreamId = record.streamEventId ?? record.stream_event_id;
  const streamId = asNumber(rawStreamId);
  if (streamId > 0) data.streamEventId = streamId;
  else if (row.firstStreamEventId > 0) data.streamEventId = row.firstStreamEventId;
  return [update(row.sessionId, "commands", data)];
}

function update(
  sessionId: string,
  kind: AgentUpdateEvent["kind"],
  data: unknown,
): AgentUpdateEvent {
  return { type: "agent.update", sessionId, kind, data } as AgentUpdateEvent;
}

function eventsForBlock(row: MaterializedRow, block: MaterializedBlock): AgentUpdateEvent[] {
  const kind = asString(block.type);
  const rawBlockCreatedAt = asNumber(block.createdAt ?? block.created_at);
  const blockCreatedAt = rawBlockCreatedAt > 0
    ? Math.floor(rawBlockCreatedAt)
    : row.createdAt && row.createdAt > 0
      ? Math.floor(row.createdAt)
      : undefined;
  if (row.role === "user") {
    if (kind !== "text") return [];
    const data: Record<string, unknown> = { text: asString(block.text) };
    if (blockCreatedAt !== undefined) data.createdAt = blockCreatedAt;
    const clientMessageId = asString(block.clientMessageId) || asString(block.client_message_id) || asString(block.id);
    if (clientMessageId) data.clientMessageId = clientMessageId;
    const source = asString(block.source);
    if (source) data.source = source;
    const name = asString(block.name);
    if (name) data.name = name;
    const actorKind = asString(block.kind);
    if (actorKind) data.kind = actorKind;
    const harness = asString(block.harness);
    if (harness) data.harness = harness;
    const runtimeId = asString(block.runtimeId) || asString(block.runtime_id);
    if (runtimeId) data.runtimeId = runtimeId;
    const parentUuid = asString(block.parentUuid);
    if (parentUuid) data.parentUuid = parentUuid;
    return [update(row.sessionId, "user_input", data)];
  }

  if (kind === "text") {
    const data: Record<string, unknown> = { text: asString(block.text) };
    if (blockCreatedAt !== undefined) data.createdAt = blockCreatedAt;
    const itemId = asString(block.itemId) || asString(block.item_id);
    if (itemId) data.itemId = itemId;
    return [update(row.sessionId, "text", data)];
  }
  if (kind === "thinking") {
    const data: Record<string, unknown> = { text: asString(block.text) };
    if (blockCreatedAt !== undefined) data.createdAt = blockCreatedAt;
    const itemId = asString(block.itemId) || asString(block.item_id);
    if (itemId) data.itemId = itemId;
    return [update(row.sessionId, "thinking", data)];
  }
  if (kind === "plan") {
    return [
      update(row.sessionId, "plan", {
        entries: Array.isArray(block.entries) ? block.entries : undefined,
        text: asString(block.text),
      }),
    ];
  }
  if (kind === "tool_call") {
    const id = asString(block.id) || `${row.id}:tool`;
    const data: Record<string, unknown> = {
      id,
      title: asString(block.name) || asString(block.title) || "tool",
      ...(blockCreatedAt !== undefined ? { createdAt: blockCreatedAt } : {}),
    };
    // C-TOOL v1 (docs/tool-call-contract.md): replay is lossless — the canonical `tool`
    // name and the STRUCTURED `input` object come back exactly as the live stream carried
    // them. Blocks that predate the structured field fall back to parsing the display
    // string (never re-stringifying it — that double-encode blanked every replayed arg).
    const tool = asString(block.tool);
    if (tool) data.tool = tool;
    const status = asString(block.status);
    if (status) data.status = status;
    const input =
      block.input !== undefined ? block.input : parseJsonMaybe(asString(block.argsJson));
    if (input !== undefined && input !== null) data.input = input;
    if (typeof block.output === "string") data.content = block.output;
    return [update(row.sessionId, "tool_call", data)];
  }
  if (kind === "turn_error") {
    const data: Record<string, unknown> = {
      outcome: "error",
      message: asString(block.message) || asString(block.reason) || "Agent turn failed",
    };
    const reason = asString(block.reason);
    if (reason) data.reason = reason;
    if (typeof block.code === "number" || typeof block.code === "string") {
      data.code = block.code;
    }
    const rawStreamId = block.streamEventId ?? block.stream_event_id;
    const streamId = asNumber(rawStreamId);
    if (streamId > 0) data.streamEventId = streamId;
    return [update(row.sessionId, "turn_end", data)];
  }
  return [];
}

/** Parse JSON text to a value; `undefined` when absent or not valid JSON. */
function parseJsonMaybe(text: string): unknown {
  if (!text) return undefined;
  try {
    return JSON.parse(text) as unknown;
  } catch {
    return undefined;
  }
}

function rowToAgentUpdates(row: MaterializedRow): AgentUpdateEvent[] {
  const content = parseContent(row.contentJson);
  const out: AgentUpdateEvent[] = [];
  for (const [index, raw] of (content.blocks ?? []).entries()) {
    const block = blockObject(raw);
    if (!block) continue;
    for (const ev of eventsForBlock(row, block)) {
      // Retain the materialized row's stream anchor. It is row provenance, not
      // proof of a distinct live source anchor for every contained block.
      const data = ev.data as Record<string, unknown> | undefined;
      if (data && typeof data === "object" && data.streamEventId === undefined) {
        data.streamEventId = row.firstStreamEventId;
      }
      // firstStreamEventId anchors the whole row, not each text block. A stable
      // row/block discriminator keeps text/tool/text and adjacent text separate.
      out.push(withMaterializedBlock(ev, row.id, index));
    }
  }
  const metadataRecords =
    content.metadata && typeof content.metadata === "object" && Array.isArray(content.metadata.records)
      ? content.metadata.records
      : [];
  for (const raw of metadataRecords) {
    const record = recordObject(raw);
    if (!record) continue;
    out.push(...eventsForMetadataRecord(row, record));
  }
  return out;
}

function mapTurn(
  sessionName: string,
  turnId: string,
  rows: MaterializedRow[],
): BaseEvent[] {
  const threadId = agentSessionThreadId(sessionName);
  // The turn id itself is the runId — the SAME id the live lane derives for this turn
  // (turn_<sessionId>_<firstStreamEventId>), so a replayed turn is idempotent for
  // id-keyed consumers instead of arriving under a second identity.
  const runId = turnId;
  let bracket: AguiBracket = newBracket();
  const body: BaseEvent[] = [];
  let turnErr: TurnEndError | null = null;

  for (const row of rows) {
    for (const ev of rowToAgentUpdates(row)) {
      if (ev.kind === "turn_end") {
        const parsed = extractTurnEndError(ev.data);
        if (parsed) turnErr = parsed;
        continue;
      }
      const mapped = acpToAguiEvents(ev, bracket);
      bracket = mapped.bracket;
      body.push(...mapped.events);
    }
  }

  const rawFirstStreamId =
    rows[0]?.turnFirstStreamEventId || rows[0]?.firstStreamEventId || turnErr?.streamEventId;
  const firstStreamId = rawFirstStreamId && rawFirstStreamId > 0 ? rawFirstStreamId : undefined;
  const rawLastStreamId = rows[0]?.turnLastStreamEventId;
  const lastStreamId = rawLastStreamId && rawLastStreamId > 0 ? rawLastStreamId : undefined;

  if (turnErr) {
    return [
      runStarted(
        threadId,
        runId,
        firstStreamId !== undefined ? { streamEventId: firstStreamId } : undefined,
      ),
      ...body,
      ...closeRun(bracket),
      runError(turnErr.message, {
        threadId,
        runId,
        ...(turnErr.streamEventId !== undefined ? { streamEventId: turnErr.streamEventId } : {}),
        ...(turnErr.code !== undefined ? { code: turnErr.code } : {}),
      }),
    ];
  }

  if (body.length === 0) return [];
  return [
    runStarted(
      threadId,
      runId,
      firstStreamId !== undefined ? { streamEventId: firstStreamId } : undefined,
    ),
    ...body,
    ...closeRun(bracket),
    runFinished(
      threadId,
      runId,
      lastStreamId !== undefined ? { streamEventId: lastStreamId } : undefined,
    ),
  ];
}

function rowFromDb(row: Row): MaterializedRow {
  const author = asString(cell(row, "author"));
  const createdAt = asNumber(cell(row, "created_at"));
  const turnFirst = asNumber(cell(row, "turn_first_stream_event_id"));
  const turnLast = asNumber(cell(row, "turn_last_stream_event_id"));
  return {
    id: asString(cell(row, "id")),
    sessionId: asString(cell(row, "session_id")),
    turnId: asString(cell(row, "turn_id")),
    ordinal: asNumber(cell(row, "ordinal")),
    role: asString(cell(row, "role")),
    author: author || undefined,
    contentJson: asString(cell(row, "content_json")),
    firstStreamEventId: asNumber(cell(row, "first_stream_event_id")),
    ...(createdAt > 0 ? { createdAt: Math.floor(createdAt) } : {}),
    ...(turnFirst > 0 ? { turnFirstStreamEventId: turnFirst } : {}),
    ...(turnLast > 0 ? { turnLastStreamEventId: turnLast } : {}),
  };
}

function mapRows(sessionName: string, rows: MaterializedRow[]): BaseEvent[] {
  const byTurn = new Map<string, MaterializedRow[]>();
  for (const row of rows) {
    const bucket = byTurn.get(row.turnId) ?? [];
    bucket.push(row);
    byTurn.set(row.turnId, bucket);
  }

  const out: BaseEvent[] = [];
  for (const [turnId, turnRows] of byTurn) {
    turnRows.sort((a, b) => a.ordinal - b.ordinal);
    out.push(...mapTurn(sessionName, turnId, turnRows));
  }
  return out;
}

/**
 * Load bounded finalized `/agent` history and the raw stream cursor to continue from.
 *
 * The live cursor is the last finalized turn's stream id, not the global materialization cursor:
 * the global cursor may sit inside an active turn. Starting after the last finalized turn lets an
 * in-flight turn replay from its beginning and then continue correctly.
 */
function defaultStreamDbPath(env: NodeJS.ProcessEnv = process.env): string {
  const explicit = env.NEXUS_STREAM_DB_PATH?.trim();
  if (explicit) return explicit.startsWith("file:") ? explicit.slice("file:".length) : explicit;
  const nexusHome = env.NEXUS_HOME?.trim() || join(homedir(), ".nexus");
  return resolveGatewayStreamDbPath(nexusHome);
}

function readStreamSnapshot(
  sessionId: string,
  deps: { streamDb?: GatewayStreamDb; storePath?: string },
): StreamLiveSnapshot | null {
  if (deps.streamDb) {
    try {
      return deps.streamDb.getLatestSnapshot(sessionId);
    } catch {
      return null;
    }
  }
  const dbPath = deps.storePath ?? defaultStreamDbPath();
  if (!existsSync(dbPath)) return null;
  let opened: GatewayStreamDb | undefined;
  try {
    opened = new GatewayStreamDb({ dbPath });
    return opened.getLatestSnapshot(sessionId);
  } catch {
    return null;
  } finally {
    opened?.close();
  }
}

function parseSnapshotEvents(
  sessionName: string,
  snapshot: StreamLiveSnapshot,
  historyTurns?: number,
): BaseEvent[] {
  if (historyTurns === 0) return [];
  let parsed: Record<string, unknown> | null = null;
  try {
    const raw = JSON.parse(snapshot.snapshotJson) as unknown;
    if (raw && typeof raw === "object" && !Array.isArray(raw)) {
      parsed = raw as Record<string, unknown>;
    }
  } catch {
    return [];
  }
  if (!parsed) return [];
  let events: BaseEvent[] = [];
  if (Array.isArray(parsed.events)) {
    events = parsed.events.filter(
      (item): item is BaseEvent => Boolean(item && typeof item === "object" && "type" in item),
    );
  } else if (Array.isArray(parsed.rows)) {
    const rows = parsed.rows.filter(
      (item): item is MaterializedRow =>
        Boolean(item && typeof item === "object" && typeof (item as MaterializedRow).turnId === "string"),
    );
    events = mapRows(sessionName, rows);
    if (historyTurns !== undefined && historyTurns > 0 && events.length > historyTurns) {
      return events.slice(events.length - historyTurns);
    }
  }
  // `events` holds one turn, however many answers it has.
  return events;
}

function parseSnapshotWsEvents(sessionId: string, snapshot: StreamLiveSnapshot): WsEvent[] {
  try {
    const raw = JSON.parse(snapshot.snapshotJson) as Record<string, unknown> | null;
    if (!raw || typeof raw !== "object" || Array.isArray(raw)) return [];
    if (Array.isArray(raw.wsEvents)) {
      return raw.wsEvents.filter(
        (ev): ev is WsEvent => Boolean(ev && typeof ev === "object" && "type" in ev),
      );
    }
    if (typeof raw.text === "string" && raw.text.length > 0) {
      return [
        {
          type: "agent.update",
          sessionId,
          kind: "text",
          data: { text: raw.text, streamEventId: snapshot.lastSeq },
        } as WsEvent,
        {
          type: "agent.update",
          sessionId,
          kind: "turn_end",
          data: { streamEventId: snapshot.lastSeq },
        } as WsEvent,
      ];
    }
    return [];
  } catch {
    return [];
  }
}

const MAX_ACCUMULATED_TURN_TEXT_CHARS = 16_384;
const MAX_TRACKED_LIVE_SESSIONS = 1_024;

/** One answer of the turn, under the id it was given out with first. */
interface LiveAnswer {
  itemId: string;
  text: string;
  aliases: string[];
  createdAt: number | null;
  firstSeq: number;
}

interface LiveTurnBuffer {
  text: string;
  answers: LiveAnswer[];
  /** Answers of the last written snapshot: a later copy may still add its own ids to them. */
  written: LiveAnswer[];
  firstTextCreatedAt: number | null;
  daemonEpoch: string;
  lastTextSeq: number;
  lastSnapshotSeq: number;
}

const liveTurnBuffers = new Map<string, LiveTurnBuffer>();

/** Clear in-memory per-session turn snapshot accumulators (test isolation). */
export function resetLiveSessionSnapshotBuffersForTests(): void {
  liveTurnBuffers.clear();
}

/**
 * Production single-writer coalesced turn-snapshot writer into Gateway-owned `stream.db`
 * (`stream_live_snapshots`). Invoked ONCE upstream of `SessionFanoutHub` fanout (never per
 * viewer), deduplicates strictly by monotonic `(daemonEpoch, seq)`, and enqueues ONE coalesced
 * latest snapshot via `streamDb.enqueueSnapshot` at finalized `turn_end` boundaries.
 */
export function recordAgentSessionLiveEventSnapshot(
  sessionId: string,
  event: WsEvent,
  deps: {
    streamDb?: GatewayStreamDb;
    storePath?: string;
    agentId?: string | null;
    daemonEpoch?: string;
    seq?: number;
    now?: () => number;
  } = {},
): boolean {
  if (event.type !== "agent.update") return false;
  const data = (event.data && typeof event.data === "object"
    ? event.data
    : {}) as Record<string, unknown>;
  const rawSeq = deps.seq ?? data.streamEventId ?? data.stream_event_id ?? data.seq;
  const seqNum = typeof rawSeq === "number" ? rawSeq : Number(rawSeq);
  const seq = Number.isFinite(seqNum) && seqNum > 0 ? Math.floor(seqNum) : 0;
  const epoch = typeof deps.daemonEpoch === "string" && deps.daemonEpoch.length > 0
    ? deps.daemonEpoch
    : typeof data.daemonEpoch === "string" && data.daemonEpoch.length > 0
      ? data.daemonEpoch
      : typeof data.epoch === "string" && data.epoch.length > 0
        ? data.epoch
        : "live";

  let buf = liveTurnBuffers.get(sessionId);
  if (!buf || buf.daemonEpoch !== epoch) {
    if (!buf && liveTurnBuffers.size >= MAX_TRACKED_LIVE_SESSIONS) {
      const oldest = liveTurnBuffers.keys().next().value;
      if (oldest !== undefined) liveTurnBuffers.delete(oldest);
    }
    buf = { text: "", answers: [], written: [], firstTextCreatedAt: null, daemonEpoch: epoch, lastTextSeq: 0, lastSnapshotSeq: 0 };
    liveTurnBuffers.set(sessionId, buf);
  }

  if (event.kind === "text") {
    // Strictly monotonic seq dedupe within an epoch: prevents duplicate delivery or replay from
    // concatenating text twice across viewers or reconnects.
    if (seq > 0 && (seq <= buf.lastTextSeq || seq <= buf.lastSnapshotSeq)) {
      return false;
    }
    if (seq > 0) {
      buf.lastTextSeq = seq;
    }
    if (buf.firstTextCreatedAt === null) {
      const rawCreatedAt = data.createdAt ?? data.created_at ?? data.timestamp ?? data.when;
      const parsedCreatedAt = typeof rawCreatedAt === "number" ? rawCreatedAt : Number(rawCreatedAt);
      if (Number.isFinite(parsedCreatedAt) && parsedCreatedAt > 0) {
        buf.firstTextCreatedAt = Math.floor(parsedCreatedAt);
      }
    }
    const rawItemId = data.itemId ?? data.item_id;
    const itemId = typeof rawItemId === "string" ? rawItemId.trim() : "";
    const aliases = Array.isArray(data.aliases)
      ? data.aliases.filter((id): id is string => typeof id === "string" && id.length > 0)
      : [];
    const chunk = typeof data.text === "string"
      ? data.text
      : typeof data.content === "string"
        ? data.content
        : "";
    if (chunk.length > 0 && buf.text.length < MAX_ACCUMULATED_TURN_TEXT_CHARS) {
      const remaining = MAX_ACCUMULATED_TURN_TEXT_CHARS - buf.text.length;
      const kept = chunk.length > remaining ? chunk.slice(0, remaining) : chunk;
      buf.text += kept;
      let answer = buf.answers.find((known) => known.itemId === itemId);
      if (!answer) {
        const rawAt = Number(data.createdAt ?? data.created_at ?? data.timestamp ?? data.when);
        answer = {
          itemId,
          text: "",
          aliases: [],
          createdAt: Number.isFinite(rawAt) && rawAt > 0 ? Math.floor(rawAt) : null,
          firstSeq: seq,
        };
        buf.answers.push(answer);
      }
      answer.text += kept;
    }
    if (itemId && aliases.length > 0) {
      const open = buf.answers.find((known) => known.itemId === itemId);
      const answer = open ?? buf.written.find((known) => known.itemId === itemId);
      if (answer) answer.aliases = [...new Set([...answer.aliases, ...aliases])];
      // The turn is already written and nothing newer is open: write it again with the ids.
      if (answer && !open && buf.answers.length === 0 && seq > buf.lastSnapshotSeq) {
        buf.lastSnapshotSeq = seq;
        return writeAnswersSnapshot(sessionId, buf.daemonEpoch, buf.written, seq, deps);
      }
    }
    return false;
  }

  if (event.kind !== "turn_end") return false;

  // Reject stale/duplicate turn_end strictly BEFORE Math.max or mutating buf.text so an
  // out-of-order replay of an older turn_end (e.g. duplicate end6 while text7 is buffered)
  // can never promote its seq or flush/wipe the in-progress turn buffer.
  if (seq > 0 && (seq <= buf.lastSnapshotSeq || seq < buf.lastTextSeq)) {
    return false;
  }

  const finalText = typeof data.text === "string" && data.text.length > 0
    ? data.text.slice(0, MAX_ACCUMULATED_TURN_TEXT_CHARS)
    : buf.text;
  const finalCreatedAt = buf.firstTextCreatedAt;
  const finalSeq = Math.max(seq, buf.lastTextSeq);
  if (finalSeq > 0 && finalSeq <= buf.lastSnapshotSeq) {
    return false;
  }
  if (finalText.length === 0 && buf.lastSnapshotSeq > 0) {
    // Never overwrite a non-empty finalized turn snapshot with an empty turn_end.
    return false;
  }
  const answers = buf.answers;
  buf.text = "";
  buf.answers = [];
  buf.written = [];
  buf.firstTextCreatedAt = null;
  if (finalSeq > 0) {
    buf.lastSnapshotSeq = finalSeq;
  }
  if (answers.some((answer) => answer.itemId)) {
    buf.written = answers;
    return writeAnswersSnapshot(sessionId, buf.daemonEpoch, answers, finalSeq, deps);
  }

  const now = Math.max(0, Math.floor((deps.now ?? Date.now)()));
  const wsEvents: WsEvent[] = [];
  const aguiEvents: BaseEvent[] = [];
  if (finalText.length > 0) {
    wsEvents.push({
      type: "agent.update",
      sessionId,
      kind: "text",
      data: {
        text: finalText,
        ...(finalSeq > 0 ? { streamEventId: finalSeq } : {}),
        ...(finalCreatedAt !== null ? { createdAt: finalCreatedAt } : {}),
      },
    } as WsEvent);
    aguiEvents.push({
      type: EventType.TEXT_MESSAGE_CONTENT,
      messageId: `snap-${sessionId}-${finalSeq}`,
      delta: finalText,
      ...(finalCreatedAt !== null ? { createdAt: finalCreatedAt } : {}),
    } as BaseEvent);
  }
  wsEvents.push({
    type: "agent.update",
    sessionId,
    kind: "turn_end",
    data: finalSeq > 0 ? { streamEventId: finalSeq } : {},
  } as WsEvent);

  return storeLiveSnapshot(sessionId, buf.daemonEpoch, finalSeq, now, {
    ...(finalText.length > 0 ? { text: finalText } : {}),
    events: aguiEvents,
    wsEvents,
  }, deps);
}

interface LiveSnapshotDeps {
  streamDb?: GatewayStreamDb;
  storePath?: string;
  agentId?: string | null;
  now?: () => number;
}

/** Each answer of a turn on its own, with the same id and aliases as in the live events. */
function writeAnswersSnapshot(
  sessionId: string,
  daemonEpoch: string,
  answers: LiveAnswer[],
  lastSeq: number,
  deps: LiveSnapshotDeps,
): boolean {
  const wsEvents = answers.map((answer, index): AgentUpdateEvent => {
    // Rising row ids, the last one with the turn's: readers skip what is not newer.
    const seq = index === answers.length - 1 ? lastSeq : answer.firstSeq;
    return update(sessionId, "text", {
      text: answer.text,
      ...(answer.itemId ? { itemId: answer.itemId } : {}),
      ...(answer.aliases.length > 0 ? { aliases: answer.aliases } : {}),
      ...(seq > 0 ? { streamEventId: seq } : {}),
      ...(answer.createdAt !== null ? { createdAt: answer.createdAt } : {}),
    });
  });
  let bracket = newBracket();
  const events: BaseEvent[] = [];
  for (const [index, event] of wsEvents.entries()) {
    const mapped = acpToAguiEvents(withMaterializedBlock(event, `snap-${lastSeq}`, index), bracket);
    bracket = mapped.bracket;
    events.push(...mapped.events);
  }
  events.push(...closeRun(bracket));
  const now = Math.max(0, Math.floor((deps.now ?? Date.now)()));
  return storeLiveSnapshot(sessionId, daemonEpoch, lastSeq, now, {
    text: answers.map((answer) => answer.text).join(""),
    events,
    wsEvents: [
      ...wsEvents,
      update(sessionId, "turn_end", lastSeq > 0 ? { streamEventId: lastSeq } : {}),
    ],
  }, deps);
}

function storeLiveSnapshot(
  sessionId: string,
  daemonEpoch: string,
  lastSeq: number,
  updatedAt: number,
  content: { text?: string; events: BaseEvent[]; wsEvents: WsEvent[] },
  deps: LiveSnapshotDeps,
): boolean {
  let opened: GatewayStreamDb | undefined;
  try {
    const targetDb = deps.streamDb
      ?? (deps.storePath ? (opened = new GatewayStreamDb({ dbPath: deps.storePath })) : getSharedGatewayStreamDb());
    targetDb.enqueueSnapshot({
      sessionId,
      agentId: deps.agentId ?? null,
      daemonEpoch,
      lastSeq,
      snapshotJson: JSON.stringify(content),
      updatedAt,
    });
    if (opened) {
      opened.flushNow();
    }
    return true;
  } catch {
    return false;
  } finally {
    opened?.close();
  }
}

/**
 * Load bounded `/agent` snapshot history and resume cursor from Gateway-owned `stream.db`.
 *
 * Daemon-internal `agent_session_turns` and `agent_session_messages` tables are retired
 * from Gateway direct SQL reads; live streaming uses daemon push events (`daemonPushRelay`)
 * and disposable `stream.db` latest snapshots (`GatewayStreamDb`).
 */
export async function loadAgentSessionSnapshot(
  sessionId: string,
  sessionName: string,
  deps: {
    client?: Client;
    historyTurns?: number;
    streamDb?: GatewayStreamDb;
    storePath?: string;
  } = {},
): Promise<AgentSessionSnapshot> {
  const snapshot = readStreamSnapshot(sessionId, deps);
  if (!snapshot) {
    return {
      events: [],
      tailAfterId: 0,
      tailCursor: { finalizedAt: 0, rowid: 0 },
    };
  }
  const events = parseSnapshotEvents(sessionName, snapshot, deps.historyTurns);
  return {
    events,
    tailAfterId: snapshot.lastSeq,
    tailCursor: { finalizedAt: snapshot.updatedAt, rowid: snapshot.lastSeq },
  };
}

/**
 * Resolve reconnect cursor from Gateway-owned `stream.db` while preserving positive `afterId`.
 */
export async function materializedCursorForStreamAfter(
  sessionId: string,
  afterId: number,
  deps: {
    client?: Client;
    streamDb?: GatewayStreamDb;
    storePath?: string;
  } = {},
): Promise<TurnCursor> {
  const normalizedAfterId = Number.isFinite(afterId) && afterId > 0 ? Math.floor(afterId) : 0;
  const snapshot = readStreamSnapshot(sessionId, deps);
  if (!snapshot) {
    return { finalizedAt: 0, rowid: normalizedAfterId };
  }
  return {
    finalizedAt: snapshot.updatedAt,
    rowid: normalizedAfterId > 0 ? normalizedAfterId : snapshot.lastSeq,
  };
}

/**
 * Event-driven agent session relay backed by `daemonPushRelay` and `stream.db` snapshot recovery.
 * Replaces the retired 500ms SQLite poll over daemon-internal `agent_session_turns`.
 */
export function createMaterializedTurnRelay(
  sessionId: string,
  deps: {
    client?: Client;
    pollMs?: number;
    afterCursor?: TurnCursor;
    shouldSkipTurn?: (turn: MaterializedTurnInfo) => boolean;
    onTurnEmitted?: (cursor: TurnCursor, turn: MaterializedTurnInfo) => void;
    streamDb?: GatewayStreamDb;
    storePath?: string;
    daemonPushConnector?: DaemonPushConnector;
    /**
     * When false (used as silence fallback under `createStoreBackedAgentSessionRelay`, which
     * already owns the primary `daemonPushRelay`), only inspect `stream.db` snapshots and
     * never attach a duplicate `createDaemonPushAgentSessionRelay`.
     */
    includeLivePush?: boolean;
  } = {},
): RelayFactory {
  return (opts) => {
    let closed = false;
    let paused = false;
    const afterSeq = deps.afterCursor?.rowid ?? 0;

    // Emit any newer latest snapshot from stream.db before live daemon push resumes.
    const emitSnapshotIfNewer = (): boolean => {
      if (closed || paused) return true;
      const snapshot = readStreamSnapshot(sessionId, deps);
      if (!snapshot || snapshot.lastSeq <= afterSeq) return true;
      const turnInfo: MaterializedTurnInfo = {
        id: `snapshot:${snapshot.daemonEpoch}:${snapshot.lastSeq}`,
        finalizedAt: snapshot.updatedAt,
        rowid: snapshot.lastSeq,
        firstStreamEventId: snapshot.lastSeq,
        lastStreamEventId: snapshot.lastSeq,
      };
      if (deps.shouldSkipTurn?.(turnInfo)) return true;
      const wsEvents = parseSnapshotWsEvents(sessionId, snapshot);
      for (const ev of wsEvents) {
        if (closed || paused) return false;
        if (opts.onEvent(ev) === false) {
          paused = true;
          return false;
        }
      }
      if (wsEvents.length > 0) {
        deps.onTurnEmitted?.({ finalizedAt: snapshot.updatedAt, rowid: snapshot.lastSeq }, turnInfo);
      }
      return true;
    };

    let snapshotDelivered = emitSnapshotIfNewer();
    const attachLivePush = deps.includeLivePush !== false;
    const connector = attachLivePush ? (deps.daemonPushConnector ?? sharedDaemonPushConnector) : undefined;
    const pushRelay = connector
      ? createDaemonPushAgentSessionRelay(sessionId, {
          connector,
          afterId: afterSeq,
        })(opts)
      : undefined;

    return {
      ready: pushRelay?.ready ?? Promise.resolve(),
      pause() {
        paused = true;
        pushRelay?.pause?.();
      },
      resume() {
        if (closed) return;
        paused = false;
        if (!snapshotDelivered) {
          snapshotDelivered = emitSnapshotIfNewer();
        }
        pushRelay?.resume?.();
      },
      close() {
        closed = true;
        pushRelay?.close();
      },
    };
  };
}
