// Lane B renderer — maps ONE contract `agent.update` event (`AgentUpdateEvent`)
// to AG-UI `BaseEvent`s, carrying a per-run `bracket` so successive updates
// open/close text & reasoning message blocks correctly, preserve stable native
// message identity across interleaved tools, and merge tool calls by id.
// `closeRun(bracket)` ENDs whatever is still open at turn-end.
//
// The event vocabulary is byte-compatible with egregore-lens's `aguiReader.ts`:
// TEXT_MESSAGE_START/CONTENT/END, REASONING_MESSAGE_START/CONTENT/END,
// TOOL_CALL_START/ARGS/RESULT. `plan` has no native AG-UI event → STATE_DELTA (a
// JSON-Patch the reader treats as a state event); `commands` → CUSTOM
// `nexus.commands` (the reader ignores CUSTOM names other than `lens.component`,
// so nothing is dropped). Run lifecycle (RUN_STARTED/FINISHED/ERROR) is emitted
// by the endpoint orchestrator, not here.
import { EventType } from "@ag-ui/client";
import type { BaseEvent } from "@ag-ui/client";
import type { WsEvent } from "@shared/types";

/** The contract `agent.update` wire event — the input this mapper consumes. */
export type AgentUpdateEvent = Extract<WsEvent, { type: "agent.update" }>;

// Internal projection metadata, not a property accepted from native wire data.
// The materialized relay passes these objects directly to the mapper and observer;
// object spreads preserve symbols, while serializing a raw wire event cannot forge them.
const materializedBlock = Symbol("nexus.materializedBlock");
const materializedTurn = Symbol("nexus.materializedTurn");

/** Turn-level provenance attached by the materialized relay, kept separate from block source IDs. */
export interface MaterializedTurnProvenance {
  turnId?: string;
  firstStreamEventId?: number;
}

type MaterializedUpdate = AgentUpdateEvent & {
  [materializedBlock]?: string;
  [materializedTurn]?: MaterializedTurnProvenance;
};

export function withMaterializedBlock(ev: AgentUpdateEvent, rowId: string, index: number): AgentUpdateEvent {
  return { ...ev, [materializedBlock]: JSON.stringify([ev.sessionId, rowId, index]) } as MaterializedUpdate;
}

export function withMaterializedTurn(
  ev: AgentUpdateEvent,
  provenance: MaterializedTurnProvenance,
): AgentUpdateEvent {
  const turnId = typeof provenance.turnId === "string" && provenance.turnId.length > 0 ? provenance.turnId : undefined;
  const firstStreamEventId =
    typeof provenance.firstStreamEventId === "number" &&
    Number.isFinite(provenance.firstStreamEventId) &&
    provenance.firstStreamEventId > 0
      ? provenance.firstStreamEventId
      : undefined;
  if (turnId === undefined && firstStreamEventId === undefined) return ev;
  return {
    ...ev,
    [materializedTurn]: {
      ...(turnId !== undefined ? { turnId } : {}),
      ...(firstStreamEventId !== undefined ? { firstStreamEventId } : {}),
    },
  } as MaterializedUpdate;
}

export function materializedTurnProvenance(ev: AgentUpdateEvent): MaterializedTurnProvenance | undefined {
  return (ev as MaterializedUpdate)[materializedTurn];
}

/** CUSTOM event name carrying a harness's advertised slash commands. */
export const NEXUS_COMMANDS_EVENT = "nexus.commands";
/** T-395: keyed compaction lifecycle (Lens `observe.py` `_parse_compaction_value`). */
export const NEXUS_COMPACTION_EVENT = "nexus.compaction";
const COMPACTION_FIELDS = [
  "operationId", "phase", "source", "trigger", "startedAt", "endedAt", "durationMs", "preTokens", "postTokens",
  "detail", "summary",
] as const;
/** T-1422: tiered delivery confirmation & structured proxy/turn error stream. */
export const NEXUS_DELIVERY_STATUS_EVENT = "nexus.delivery_status";
const DELIVERY_STATUS_FIELDS = [
  "kind", "tier", "state", "confirmed", "confirmedBy", "proxyRouted", "nativePosition", "orderKey",
  "agentId", "clientMessageId", "provider", "harness", "accountRef", "model",
  "status", "errorKind", "retryAfterMs", "quotaExhausted", "resetAt", "reason",
  "externalHolder", "externalHolderCleared", "clearStaleTools", "clearNotResponding", "ts",
] as const;

/** CUSTOM event name carrying a content-free unresolved equal-text pairing record. */
export const NEXUS_UNRESOLVED_TEXT_PAIRING_EVENT = "nexus.unresolved_text_pairing";

// --- bracket state ----------------------------------------------------------

/** Which streaming message channel is currently open (at most one). */
type OpenChannel = "text" | "reasoning" | null;

const MAX_SEEN_TOOL_STREAM_IDS = 64;

/** Per-tool-call state within a single run bracket. */
export interface ToolCallBracketState {
  /** Terminal status already observed for this tool call (sticky once closed). */
  terminalStatus?: string;
  /** Bounded set of defined `streamEventId`s already emitted for this tool call's results. */
  seenResultStreamEventIds?: Set<number>;
  /** Bounded set of defined `streamEventId`s already emitted for this tool call's args. */
  seenArgsStreamEventIds?: Set<number>;
}

function rememberBoundedId(set: Set<number> | undefined, id: number): Set<number> {
  const next = set ?? new Set<number>();
  if (!next.has(id) && next.size >= MAX_SEEN_TOOL_STREAM_IDS) {
    const oldest = next.values().next().value;
    if (oldest !== undefined) next.delete(oldest);
  }
  next.add(id);
  return next;
}

/**
 * Per-run bracketing state. `messageId` is the id of the currently-open text /
 * reasoning message (AG-UI brackets a message by a stable id across its
 * START/CONTENT/END). `openToolIds` tracks tool-call ids already STARTed so a
 * later update for the same id merges (ARGS/RESULT) instead of re-opening, and
 * `toolStates` tracks terminal status and last emitted patches so exact replays
 * are suppressed while genuine delayed content/args patches still merge cleanly.
 */
export interface AguiBracket {
  openChannel: OpenChannel;
  messageId: string | null;
  /** Native harness item id for the open message, when the stream supplies one. */
  messageItemId: string | null;
  messageBlockId: string | null;
  openToolIds: Set<string>;
  toolStates: Map<string, ToolCallBracketState>;
  userInputEchoes: Map<string, string | null>;
  userInputsByParentUuid: Map<string, { messageId: string; text: string }>;
  /** Message IDs already closed in this run (prevents duplicate AG-UI messageIds on reopen). */
  closedMessageIds: Set<string>;
  /** Monotonic counter for legacy rows missing a producer-stamped id. */
  seq: number;
}

/** A fresh, empty bracket for the start of a run. */
export function newBracket(): AguiBracket {
  return {
    openChannel: null,
    messageId: null,
    messageItemId: null,
    messageBlockId: null,
    openToolIds: new Set(),
    toolStates: new Map(),
    userInputEchoes: new Map(),
    userInputsByParentUuid: new Map(),
    closedMessageIds: new Set(),
    seq: 0,
  };
}

// --- event constructors (typed; widened to BaseEvent) -----------------------

const textStart = (messageId: string, createdAt?: number): BaseEvent =>
  ({
    type: EventType.TEXT_MESSAGE_START,
    messageId,
    role: "assistant",
    ...(createdAt !== undefined ? { createdAt } : {}),
  }) as BaseEvent;
const userStart = (messageId: string, createdAt?: number): BaseEvent =>
  ({
    type: EventType.TEXT_MESSAGE_START,
    messageId,
    role: "user",
    ...(createdAt !== undefined ? { createdAt } : {}),
  }) as BaseEvent;
const textContent = (messageId: string, delta: string, createdAt?: number): BaseEvent =>
  ({
    type: EventType.TEXT_MESSAGE_CONTENT,
    messageId,
    delta,
    ...(createdAt !== undefined ? { createdAt } : {}),
  }) as BaseEvent;
const textEnd = (messageId: string, createdAt?: number): BaseEvent =>
  ({
    type: EventType.TEXT_MESSAGE_END,
    messageId,
    ...(createdAt !== undefined ? { createdAt } : {}),
  }) as BaseEvent;

const reasoningStart = (messageId: string, createdAt?: number): BaseEvent =>
  ({
    type: EventType.REASONING_MESSAGE_START,
    messageId,
    role: "reasoning",
    ...(createdAt !== undefined ? { createdAt } : {}),
  }) as BaseEvent;
const reasoningContent = (messageId: string, delta: string, createdAt?: number): BaseEvent =>
  ({
    type: EventType.REASONING_MESSAGE_CONTENT,
    messageId,
    delta,
    ...(createdAt !== undefined ? { createdAt } : {}),
  }) as BaseEvent;
const reasoningEnd = (messageId: string): BaseEvent =>
  ({ type: EventType.REASONING_MESSAGE_END, messageId }) as BaseEvent;

const toolStart = (toolCallId: string, toolCallName: string, createdAt?: number): BaseEvent =>
  ({
    type: EventType.TOOL_CALL_START,
    toolCallId,
    toolCallName,
    ...(createdAt !== undefined ? { createdAt } : {}),
  }) as BaseEvent;
const toolArgs = (toolCallId: string, delta: string): BaseEvent =>
  // Canonical input is a whole structured value, not a string fragment. Older
  // consumers must be paired before rollout; absence of append remains a delta.
  ({ type: EventType.TOOL_CALL_ARGS, toolCallId, delta, append: false }) as BaseEvent;
const toolResult = (
  toolCallId: string,
  content: string,
  messageId: string,
  status?: string,
  append?: boolean,
): BaseEvent => {
  const ev: Record<string, unknown> = {
    type: EventType.TOOL_CALL_RESULT,
    messageId,
    toolCallId,
    content,
    role: "tool",
  };
  if (status !== undefined) ev.status = status;
  if (append !== undefined) ev.append = append;
  return ev as BaseEvent;
};

const stateDelta = (delta: unknown[]): BaseEvent =>
  ({ type: EventType.STATE_DELTA, delta }) as BaseEvent;
const customEvent = (name: string, value: unknown): BaseEvent =>
  ({ type: EventType.CUSTOM, name, value }) as BaseEvent;

// --- helpers ----------------------------------------------------------------

/** Other ids of the same item, beside the id it was given out with first. */
const withAliases = (event: BaseEvent, data: Record<string, unknown>): BaseEvent => {
  const aliases = Array.isArray(data.aliases)
    ? data.aliases.filter((id): id is string => typeof id === "string" && id.length > 0)
    : [];
  return aliases.length > 0 ? ({ ...event, aliases } as BaseEvent) : event;
};

const asRecord = (v: unknown): Record<string, unknown> =>
  typeof v === "object" && v !== null ? (v as Record<string, unknown>) : {};

const str = (v: unknown): string | undefined =>
  typeof v === "string" ? v : undefined;

const has = (obj: Record<string, unknown>, key: string): boolean =>
  Object.prototype.hasOwnProperty.call(obj, key);

function extractCreatedAtMs(data: Record<string, unknown>): number | undefined {
  for (const key of ["createdAt", "created_at", "timestamp", "when"] as const) {
    const raw = data[key];
    if (typeof raw === "number" && Number.isFinite(raw) && raw > 0) {
      return Math.floor(raw);
    }
    if (typeof raw === "string") {
      const trimmed = raw.trim();
      if (!trimmed) continue;
      if (/^\d+$/.test(trimmed)) {
        const parsed = Number(trimmed);
        if (Number.isFinite(parsed) && parsed > 0) return Math.floor(parsed);
      } else {
        const parsed = Date.parse(trimmed);
        if (Number.isFinite(parsed) && parsed > 0) return Math.floor(parsed);
      }
    }
  }
  return undefined;
}

function userInputMetadata(data: Record<string, unknown>): Record<string, unknown> {
  const metadata: Record<string, unknown> = {};
  const source = str(data.source);
  if (source) metadata.source = source;
  const name = str(data.name);
  if (name) metadata.name = name;
  const kind = str(data.kind);
  if (kind) metadata.kind = kind;
  const harness = str(data.harness);
  if (harness) metadata.harness = harness;
  const runtimeId = str(data.runtimeId) ?? str(data.runtime_id);
  if (runtimeId) metadata.runtimeId = runtimeId;
  const turnOrigin = str(data.turnOrigin) ?? str(data.turn_origin);
  if (turnOrigin) metadata.turnOrigin = turnOrigin;
  if (data.isMeta === true || data.is_meta === true) metadata.isMeta = true;
  const wakeupSource = str(data.wakeupSource) ?? str(data.wakeup_source);
  if (wakeupSource) metadata.wakeupSource = wakeupSource;
  return metadata;
}

function streamEventId(data: Record<string, unknown>): number | undefined {
  const raw = data.streamEventId ?? data.stream_event_id;
  const n = typeof raw === "number" ? raw : Number(raw);
  return Number.isFinite(n) && n > 0 ? n : undefined;
}

function positiveInt(raw: unknown): number | undefined {
  const n = typeof raw === "number" ? raw : Number(raw);
  return Number.isSafeInteger(n) && n > 0 ? n : undefined;
}

function nonEmptyStr(raw: unknown): string | undefined {
  return typeof raw === "string" && raw.trim().length > 0 ? raw.trim() : undefined;
}

function withStreamEventId(events: BaseEvent[], data: Record<string, unknown>): BaseEvent[] {
  const id = streamEventId(data);
  const stepNumber = positiveInt(data.stepNumber ?? data.step_number);
  const stepId = nonEmptyStr(data.stepId ?? data.step_id);
  const turnId = nonEmptyStr(data.turnId ?? data.turn_id);
  const helperId = nonEmptyStr(data.helperId ?? data.helper_id);
  const parentTurnId = nonEmptyStr(data.parentTurnId ?? data.parent_turn_id);
  if (
    id === undefined &&
    stepNumber === undefined &&
    stepId === undefined &&
    turnId === undefined &&
    helperId === undefined &&
    parentTurnId === undefined
  ) {
    return events;
  }
  const extra: Record<string, unknown> = {};
  if (id !== undefined) extra.streamEventId = id;
  if (stepNumber !== undefined) extra.stepNumber = stepNumber;
  if (stepId !== undefined) extra.stepId = stepId;
  if (turnId !== undefined) extra.turnId = turnId;
  if (helperId !== undefined) extra.helperId = helperId;
  if (parentTurnId !== undefined) extra.parentTurnId = parentTurnId;
  return events.map((ev) => ({ ...(ev as Record<string, unknown>), ...extra }) as unknown as BaseEvent);
}

/** Non-crashing guard id for pre-cutover rows that predate producer-stamped IDs. */
function missingIdGuard(
  sessionId: string,
  kind: "msg" | "user",
  seq: number,
  blockId?: string,
): string {
  if (blockId !== undefined) return `legacy-block:${encodeURIComponent(blockId)}:${kind}`;
  return `legacy:${sessionId}:${kind}:${seq}`;
}

/** Terminal tool-call statuses that close an open tool call even without output text. */
const TERMINAL_TOOL_STATUSES = new Set([
  "completed",
  "done",
  "success",
  "failed",
  "error",
  "cancelled",
  "canceled",
]);

function isTerminalToolStatus(status: string | undefined): boolean {
  return status !== undefined && TERMINAL_TOOL_STATUSES.has(status.trim().toLowerCase());
}

/** Convert tool output payloads into displayable text without dropping structured JSON. */
function toolContent(v: unknown): string | undefined {
  if (v === undefined || v === null) return undefined;
  if (typeof v === "string") return v;
  try {
    return JSON.stringify(v, null, 2);
  } catch {
    return String(v);
  }
}

/** Close whatever message channel is open, appending its END event. */
function endOpenChannel(b: AguiBracket, out: BaseEvent[]): void {
  if (b.openChannel === "text" && b.messageId) {
    out.push(textEnd(b.messageId));
    b.closedMessageIds.add(b.messageId);
  } else if (b.openChannel === "reasoning" && b.messageId) {
    out.push(reasoningEnd(b.messageId));
    b.closedMessageIds.add(b.messageId);
  }
  if (b.messageItemId) {
    b.closedMessageIds.add(b.messageItemId);
  }
  b.openChannel = null;
  b.messageId = null;
  b.messageItemId = null;
  b.messageBlockId = null;
}

// --- OUT mapping ------------------------------------------------------------

/**
 * Map one `agent.update` → AG-UI events, threading the bracket. Opens a block on
 * a channel transition, CONTENT on each delta, and ENDs the previous block on a
 * channel change. Producer-stamped `data.itemId` / `data.clientMessageId` pass
 * through verbatim without Gateway-side synthesis; pre-cutover rows missing an ID
 * are guarded so AG-UI SSE never crashes. Tool calls merge by `data.id` — START
 * once, then ARGS / RESULT on later updates for that id.
 *
 * Returns the events to emit + the advanced bracket (caller threads it forward).
 */
export function acpToAguiEvents(
  ev: AgentUpdateEvent,
  bracket: AguiBracket,
): { events: BaseEvent[]; bracket: AguiBracket } {
  // Clone so the function is pure w.r.t. the input bracket value.
  const b: AguiBracket = {
    openChannel: bracket.openChannel,
    messageId: bracket.messageId,
    messageItemId: bracket.messageItemId,
    messageBlockId: bracket.messageBlockId,
    openToolIds: new Set(bracket.openToolIds),
    toolStates: new Map(
      Array.from(bracket.toolStates, ([toolId, state]) => [
        toolId,
        {
          terminalStatus: state.terminalStatus,
          seenResultStreamEventIds: state.seenResultStreamEventIds
            ? new Set(state.seenResultStreamEventIds)
            : undefined,
          seenArgsStreamEventIds: state.seenArgsStreamEventIds
            ? new Set(state.seenArgsStreamEventIds)
            : undefined,
        },
      ]),
    ),
    userInputEchoes: new Map(bracket.userInputEchoes),
    userInputsByParentUuid: new Map(bracket.userInputsByParentUuid),
    closedMessageIds: new Set(bracket.closedMessageIds),
    seq: bracket.seq,
  };
  const out: BaseEvent[] = [];
  const data = asRecord(ev.data);
  const createdAt = extractCreatedAtMs(data);
  const blockId = (ev as MaterializedUpdate)[materializedBlock];

  switch (ev.kind) {
    case "text":
    case "thinking": {
      if (ev.kind === "thinking" && str(data.status) === "compaction") {
        // Legacy Claude codec.rs compaction status marker (`kind: "thinking", status: "compaction",
        // text: ""`, no `itemId`): never emit reasoning brackets or `messageId: undefined`, and
        // never cut an open streaming text/reasoning block.
        break;
      }
      if (ev.kind === "text" && Array.isArray(data.aliases) && !str(data.text)) {
        // A later copy of an answer that is already out: the same id, its own ids beside it, and
        // no text, because the text went out with the first copy.
        const messageId = str(data.itemId)?.trim();
        if (messageId) {
          if (b.openChannel) endOpenChannel(b, out);
          out.push(withAliases(textStart(messageId, createdAt), data), textEnd(messageId, createdAt));
        }
        break;
      }
      const channel: OpenChannel = ev.kind === "text" ? "text" : "reasoning";
      const rawItemId = str(data.itemId) ?? str(data.item_id);
      const itemId = rawItemId && rawItemId.trim().length > 0 ? rawItemId.trim() : null;
      // A channel switch closes the previous message block first.
      if (b.openChannel && b.openChannel !== channel) endOpenChannel(b, out);
      // Native item ids distinguish adjacent messages even when their AG-UI channel is the same.
      if (b.openChannel === channel && b.messageItemId !== itemId) endOpenChannel(b, out);
      if (b.openChannel === channel && itemId === null && b.messageBlockId !== (blockId ?? null)) endOpenChannel(b, out);
      if (b.openChannel !== channel) {
        let messageId = itemId ?? missingIdGuard(ev.sessionId, "msg", ++b.seq, blockId);
        if (b.closedMessageIds.has(messageId)) {
          messageId = `${messageId}#${++b.seq}`;
        }
        b.openChannel = channel;
        b.messageId = messageId;
        b.messageItemId = itemId;
        b.messageBlockId = itemId === null ? blockId ?? null : null;
        out.push(
          channel === "text"
            ? withAliases(textStart(messageId, createdAt), data)
            : reasoningStart(messageId, createdAt),
        );
      }
      const delta = str(data.text) ?? "";
      const messageId = b.messageId as string;
      out.push(
        channel === "text"
          ? textContent(messageId, delta, createdAt)
          : reasoningContent(messageId, delta, createdAt),
      );
      break;
    }

    case "tool_call": {
      const id = str(data.id) ?? str(data.toolCallId);
      if (!id) break; // can't key a tool call without an id — drop defensively
      const existing = b.toolStates.get(id);
      const state: ToolCallBracketState = existing
        ? {
            terminalStatus: existing.terminalStatus,
            seenResultStreamEventIds: existing.seenResultStreamEventIds
              ? new Set(existing.seenResultStreamEventIds)
              : undefined,
            seenArgsStreamEventIds: existing.seenArgsStreamEventIds
              ? new Set(existing.seenArgsStreamEventIds)
              : undefined,
          }
        : {};
      const isNewTool = !b.openToolIds.has(id);
      const sourceId = streamEventId(data);

      if (isNewTool) {
        // Stable native text items may contain tool activity between deltas. Keep that message open
        // so the tool events retain their temporal position without splitting one assistant item
        // into multiple bubbles. Legacy/unkeyed text and reasoning close only when a brand-new tool
        // starts — merging later args/result patches onto an existing tool must not split open text.
        if (b.openChannel && !(b.openChannel === "text" && b.messageItemId)) {
          endOpenChannel(b, out);
        }
        // C-TOOL v1: `tool` is the canonical machine name; `title` is display-only
        // (for ACP harnesses it is the whole command line) and only a fallback here.
        const name = str(data.tool) ?? str(data.title) ?? str(data.kind) ?? "tool";
        b.openToolIds.add(id);
        out.push(withAliases(toolStart(id, name, createdAt), data));
      }

      // Structured args (`input`, an object) → ARGS, stringified exactly ONCE — the
      // consumer must get JSON that parses back to the original object.
      // Suppress ONLY exact same-occurrence replays identified by a defined streamEventId.
      if (has(data, "input") && data.input !== null) {
        const isExactArgsReplay =
          sourceId !== undefined && state.seenArgsStreamEventIds?.has(sourceId) === true;
        if (!isExactArgsReplay) {
          if (sourceId !== undefined) {
            state.seenArgsStreamEventIds = rememberBoundedId(state.seenArgsStreamEventIds, sourceId);
          }
          out.push(toolArgs(id, JSON.stringify(data.input)));
        }
      }

      const outputSource = has(data, "content")
        ? data.content
        : has(data, "output")
          ? data.output
          : undefined;
      const content = toolContent(outputSource);
      const rawStatus = str(data.status);
      const rawTerminal = isTerminalToolStatus(rawStatus);
      // Sticky terminal status: once closed, never revert back to running/in_progress on late updates.
      const effectiveStatus = rawTerminal ? rawStatus : state.terminalStatus ?? rawStatus;
      const effectiveTerminal = isTerminalToolStatus(effectiveStatus);

      if (content !== undefined) {
        // Pass through the native delta-vs-snapshot operation unchanged from rawStatus.
        // Suppress ONLY exact same-occurrence replays identified by a defined streamEventId.
        const isExactResultReplay =
          sourceId !== undefined && state.seenResultStreamEventIds?.has(sourceId) === true;
        if (!isExactResultReplay) {
          const append = rawStatus === "in_progress" && !has(data, "content");
          if (sourceId !== undefined) {
            state.seenResultStreamEventIds = rememberBoundedId(state.seenResultStreamEventIds, sourceId);
          }
          // RESULT requires a messageId; tie it to the tool-call id deterministically.
          out.push(toolResult(id, content, `${id}:result`, effectiveStatus, append));
        }
      } else if (rawTerminal && rawStatus !== undefined) {
        // Status-only terminal completion: close with empty append-mode result so consumers
        // preserve previously streamed bytes while closing the call. Skip redundant second
        // status-only closure for the same terminal status or same streamEventId.
        const isExactStatusReplay =
          sourceId !== undefined && state.seenResultStreamEventIds?.has(sourceId) === true;
        const isSameTerminalStatus =
          state.terminalStatus !== undefined &&
          state.terminalStatus.trim().toLowerCase() === rawStatus.trim().toLowerCase();
        if (!isExactStatusReplay && !isSameTerminalStatus) {
          if (sourceId !== undefined) {
            state.seenResultStreamEventIds = rememberBoundedId(state.seenResultStreamEventIds, sourceId);
          }
          out.push(toolResult(id, "", `${id}:result`, effectiveStatus, true));
        }
      }

      if (effectiveTerminal && effectiveStatus !== undefined) {
        state.terminalStatus = effectiveStatus;
      }
      b.toolStates.set(id, state);
      break;
    }

    case "plan": {
      // No native AG-UI plan event → a JSON-Patch STATE_DELTA replacing `/plan`.
      // The lens reader recognizes STATE_DELTA as a state event (tolerated).
      const entries = Array.isArray(data.entries) ? data.entries : [];
      out.push(stateDelta([{ op: "replace", path: "/plan", value: entries }]));
      break;
    }

    case "commands": {
      // Out of the core render path → a CUSTOM fact (reader ignores unknown names) without
      // closing any open text/reasoning message block.
      if (str(data.status) === "unresolved_text_pairing") {
        const resolution = str(data.resolution);
        const candidateOrigins = Array.isArray(data.candidateOrigins)
          ? data.candidateOrigins
          : undefined;
        out.push(
          customEvent(NEXUS_UNRESOLVED_TEXT_PAIRING_EVENT, {
            sessionId: ev.sessionId,
            status: "unresolved_text_pairing",
            ...(resolution ? { resolution } : {}),
            ...(candidateOrigins ? { candidateOrigins } : {}),
          }),
        );
        break;
      }
      const commands = Array.isArray(data.commands) ? data.commands : [];
      out.push(customEvent(NEXUS_COMMANDS_EVENT, { sessionId: ev.sessionId, commands }));
      break;
    }

    case "user_input": {
      // A user-role turn the harness received — the operator's typed input (from this web view,
      // the TUI, or another operator) or a daemon-injected batch. Emit a COMPLETE user-role message
      // block (start→content→end) so it renders as the user's line. This is what makes the web view
      // and the `nexus attach` TUI mirror each other: it rides the same session stream.
      if (b.openChannel) endOpenChannel(b, out);
      const text = str(data.text) ?? "";
      const rawClientMessageId = str(data.clientMessageId) ?? str(data.client_message_id);
      const explicitMessageId =
        rawClientMessageId && rawClientMessageId.trim().length > 0 ? rawClientMessageId.trim() : null;
      const rawParentUuid = str(data.parentUuid);
      const parentUuid = rawParentUuid && rawParentUuid.trim().length > 0 ? rawParentUuid.trim() : null;
      if (parentUuid) {
        const priorForParent = b.userInputsByParentUuid.get(parentUuid);
        if (priorForParent && priorForParent.text === text) {
          break;
        }
      }
      const scopedMessageId = explicitMessageId ?? (blockId === undefined ? null
        : missingIdGuard(ev.sessionId, "user", 0, blockId));
      const seenMessageId = b.userInputEchoes.get(text);
      if (
        seenMessageId !== undefined &&
        (scopedMessageId === null || seenMessageId === null || scopedMessageId === seenMessageId)
      ) {
        if (seenMessageId === null && explicitMessageId !== null) {
          b.userInputEchoes.set(text, explicitMessageId);
        }
        break;
      }
      const messageId =
        scopedMessageId ?? missingIdGuard(ev.sessionId, "user", ++b.seq);
      b.userInputEchoes.set(text, messageId);
      if (parentUuid) {
        b.userInputsByParentUuid.set(parentUuid, { messageId, text });
      }
      const metadata = userInputMetadata(data);
      out.push(
        withAliases({ ...(userStart(messageId, createdAt) as Record<string, unknown>), ...metadata } as unknown as BaseEvent, data),
        { ...(textContent(messageId, text, createdAt) as Record<string, unknown>), ...metadata } as unknown as BaseEvent,
        { ...(textEnd(messageId, createdAt) as Record<string, unknown>), ...metadata } as unknown as BaseEvent,
      );
      break;
    }

    case "compaction": {
      // T-395: a keyed compaction lifecycle fact → CUSTOM nexus.compaction. It sits outside any
      // text/reasoning block, so an open streaming message is not cut. Only known fields cross,
      // and the session is the stream's own (clients check the binding).
      const value: Record<string, unknown> = { sessionId: ev.sessionId };
      for (const key of COMPACTION_FIELDS) if (has(data, key)) value[key] = data[key];
      out.push(customEvent(NEXUS_COMPACTION_EVENT, value));
      break;
    }

    case "delivery_status": {
      // T-1422: tiered delivery confirmation / structured proxy or turn error → CUSTOM nexus.delivery_status.
      const value: Record<string, unknown> = { sessionId: ev.sessionId };
      for (const key of DELIVERY_STATUS_FIELDS) if (has(data, key)) value[key] = data[key];
      out.push(customEvent(NEXUS_DELIVERY_STATUS_EVENT, value));
      break;
    }

    case "turn_end": {
      // Pure lifecycle marker (the turn is complete) — no renderable AG-UI event. The observe
      // orchestrator detects it (isTurnEnd) and emits `closeRun` + RUN_FINISHED, which closes the
      // streaming row. Nothing to map here.
      break;
    }

    default: {
      // Exhaustiveness guard — a new kind would surface here at compile time.
      const _never: never = ev.kind;
      void _never;
    }
  }

  return { events: withStreamEventId(out, data), bracket: b };
}

/** END any still-open message block at turn-end. Tool calls need no END here. */
export function closeRun(bracket: AguiBracket): BaseEvent[] {
  const out: BaseEvent[] = [];
  if (bracket.openChannel === "text" && bracket.messageId)
    out.push(textEnd(bracket.messageId));
  else if (bracket.openChannel === "reasoning" && bracket.messageId)
    out.push(reasoningEnd(bracket.messageId));
  return out;
}
