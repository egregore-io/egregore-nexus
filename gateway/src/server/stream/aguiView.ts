import { EventType, type BaseEvent } from "@ag-ui/client";

import {
  agentSessionThreadId,
  extractStreamEventId,
  extractTurnEndError,
  rememberBoundedKey,
  runError,
  runFinished,
  runStarted,
} from "../agui/_sseCore";
import {
  acpToAguiEvents,
  closeRun,
  newBracket,
  type AgentUpdateEvent,
  type AguiBracket,
} from "../agui/mapAgentUpdate";
import type { SessionFanoutFrame } from "./sessionFanout";

export const NEXUS_TEXT_PREVIEW_EVENT = "nexus.text_preview";
export const NEXUS_TEXT_PREVIEW_CLEAR_EVENT = "nexus.text_preview_clear";

export interface AguiViewFrame {
  cursor?: string;
  epoch?: string;
  events: BaseEvent[];
  /** Strictly ephemeral events emitted in the same flush with zero cursor/epoch/streamEventId. */
  ephemeralEvents?: BaseEvent[];
}

export interface AguiSessionViewOptions {
  liveTextPreview?: boolean;
  agentId?: string;
}

export class AguiSessionView {
  private bracket: AguiBracket = newBracket();
  private open = false;
  private runId = "";
  private readonly seenTerminalKeys = new Set<string>();
  private readonly liveTextPreview: boolean;
  private readonly fallbackAgentId?: string;
  private activePreview: { previewId: string; agentId?: string } | null = null;

  constructor(private readonly sessionId: string, options: AguiSessionViewOptions = {}) {
    this.liveTextPreview = options.liveTextPreview === true;
    this.fallbackAgentId = options.agentId?.trim() || undefined;
  }

  private previewClearEvent(
    previewId: string,
    reason: string,
    agentId?: string,
    messageId?: string,
  ): BaseEvent {
    const resolvedAgentId = agentId ?? this.fallbackAgentId;
    return {
      type: EventType.CUSTOM,
      name: NEXUS_TEXT_PREVIEW_CLEAR_EVENT,
      value: {
        sessionId: this.sessionId,
        ...(resolvedAgentId ? { agentId: resolvedAgentId } : {}),
        previewId,
        reason,
        ...(messageId ? { messageId } : {}),
      },
    } as BaseEvent;
  }

  project(frame: SessionFanoutFrame): AguiViewFrame | null {
    if (frame.lane === "terminal") return null;
    if (frame.lane === "preview") {
      if (!this.liveTextPreview) return null;
      const ephemeralEvents: BaseEvent[] = [];
      const resolvedAgentId = frame.agentId ?? this.fallbackAgentId;
      if (frame.kind === "text_preview") {
        if (this.activePreview && this.activePreview.previewId !== frame.previewId) {
          ephemeralEvents.push(
            this.previewClearEvent(
              this.activePreview.previewId,
              "tool_call",
              this.activePreview.agentId,
            ),
          );
        }
        this.activePreview = { previewId: frame.previewId, agentId: resolvedAgentId };
        ephemeralEvents.push({
          type: EventType.CUSTOM,
          name: NEXUS_TEXT_PREVIEW_EVENT,
          value: {
            sessionId: this.sessionId,
            ...(resolvedAgentId ? { agentId: resolvedAgentId } : {}),
            previewId: frame.previewId,
            seq: frame.seq,
            offset: frame.offset,
            delta: frame.delta,
            done: frame.done,
          },
        } as BaseEvent);
      } else {
        if (this.activePreview?.previewId === frame.previewId) {
          this.activePreview = null;
        }
        ephemeralEvents.push(
          this.previewClearEvent(frame.previewId, frame.reason, resolvedAgentId),
        );
      }
      return { events: [], ephemeralEvents };
    }
    if (frame.lane === "gap") {
      this.open = false;
      this.bracket = newBracket();
      this.activePreview = null;
      return {
        cursor: frame.cursor,
        epoch: frame.epoch,
        events: [{
          type: EventType.CUSTOM,
          name: "nexus.session.resync",
          value: {
            reason: frame.reason,
            cursor: frame.cursor,
            daemonBootId: frame.epoch,
          },
        } as BaseEvent],
      };
    }
    const update = frame.event as AgentUpdateEvent;
    const threadId = agentSessionThreadId(this.sessionId);
    const frameStreamId = Number.isFinite(frame.id) && frame.id > 0 ? frame.id : undefined;
    const events: BaseEvent[] = [];
    const ephemeralEvents: BaseEvent[] = [];
    if (update.kind === "turn_end") {
      if (this.liveTextPreview && this.activePreview) {
        const prev = this.activePreview;
        this.activePreview = null;
        ephemeralEvents.push(this.previewClearEvent(prev.previewId, "turn_end", prev.agentId));
      }
      const turnErr = extractTurnEndError(update.data);
      const endStreamId = turnErr?.streamEventId ?? extractStreamEventId(update.data) ?? frameStreamId;
      const terminalKey = endStreamId !== undefined ? `${frame.epoch}:${endStreamId}` : undefined;
      if (terminalKey !== undefined && this.seenTerminalKeys.has(terminalKey)) {
        return {
          cursor: frame.cursor,
          epoch: frame.epoch,
          events,
          ...(ephemeralEvents.length > 0 ? { ephemeralEvents } : {}),
        };
      }
      if (turnErr) {
        if (terminalKey !== undefined) rememberBoundedKey(this.seenTerminalKeys, terminalKey);
        if (!this.open) {
          const runId = `turn_${this.sessionId}_${endStreamId ?? frame.id}`;
          this.bracket = newBracket();
          events.push(
            runStarted(
              threadId,
              runId,
              endStreamId !== undefined ? { streamEventId: endStreamId } : undefined,
            ),
            runError(turnErr.message, {
              threadId,
              runId,
              ...(endStreamId !== undefined ? { streamEventId: endStreamId } : {}),
              ...(turnErr.code !== undefined ? { code: turnErr.code } : {}),
            }),
          );
        } else {
          events.push(
            ...closeRun(this.bracket),
            runError(turnErr.message, {
              threadId,
              runId: this.runId,
              ...(endStreamId !== undefined ? { streamEventId: endStreamId } : {}),
              ...(turnErr.code !== undefined ? { code: turnErr.code } : {}),
            }),
          );
          this.open = false;
          this.bracket = newBracket();
        }
        return {
          cursor: frame.cursor,
          epoch: frame.epoch,
          events,
          ...(ephemeralEvents.length > 0 ? { ephemeralEvents } : {}),
        };
      }
      if (this.open) {
        if (terminalKey !== undefined) rememberBoundedKey(this.seenTerminalKeys, terminalKey);
        events.push(
          ...closeRun(this.bracket),
          runFinished(
            threadId,
            this.runId,
            endStreamId !== undefined ? { streamEventId: endStreamId } : undefined,
          ),
        );
        this.open = false;
        this.bracket = newBracket();
      }
      return {
        cursor: frame.cursor,
        epoch: frame.epoch,
        events,
        ...(ephemeralEvents.length > 0 ? { ephemeralEvents } : {}),
      };
    }
    if (!this.open) {
      const startStreamId = extractStreamEventId(update.data) ?? frameStreamId;
      this.open = true;
      this.runId = `turn_${this.sessionId}_${startStreamId ?? frame.id}`;
      events.push(
        runStarted(
          threadId,
          this.runId,
          startStreamId !== undefined ? { streamEventId: startStreamId } : undefined,
        ),
      );
    }
    const mapped = acpToAguiEvents(update, this.bracket);
    this.bracket = mapped.bracket;
    events.push(...mapped.events);
    if (this.liveTextPreview && this.activePreview && update.kind === "text") {
      const canonicalMessageId = extractAssistantMessageId(mapped.events);
      if (canonicalMessageId) {
        const prev = this.activePreview;
        this.activePreview = null;
        ephemeralEvents.push(
          this.previewClearEvent(prev.previewId, "canonical_text", prev.agentId, canonicalMessageId),
        );
      }
    }
    return {
      cursor: frame.cursor,
      epoch: frame.epoch,
      events,
      ...(ephemeralEvents.length > 0 ? { ephemeralEvents } : {}),
    };
  }
}

function extractAssistantMessageId(events: BaseEvent[]): string | undefined {
  for (const ev of events) {
    const rec = ev as Record<string, unknown>;
    if (
      (rec.type === EventType.TEXT_MESSAGE_START && rec.role === "assistant")
      || rec.type === EventType.TEXT_MESSAGE_CONTENT
    ) {
      if (typeof rec.messageId === "string" && rec.messageId.length > 0) {
        return rec.messageId;
      }
    }
  }
  return undefined;
}
