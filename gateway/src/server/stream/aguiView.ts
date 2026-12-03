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

export interface AguiViewFrame {
  cursor: string;
  epoch: string;
  events: BaseEvent[];
}

export class AguiSessionView {
  private bracket: AguiBracket = newBracket();
  private open = false;
  private runId = "";
  private readonly seenTerminalKeys = new Set<string>();

  constructor(private readonly sessionId: string) {}

  project(frame: SessionFanoutFrame): AguiViewFrame | null {
    if (frame.lane === "terminal") return null;
    if (frame.lane === "gap") {
      this.open = false;
      this.bracket = newBracket();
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
    if (update.kind === "turn_end") {
      const turnErr = extractTurnEndError(update.data);
      const endStreamId = turnErr?.streamEventId ?? extractStreamEventId(update.data) ?? frameStreamId;
      const terminalKey = endStreamId !== undefined ? `${frame.epoch}:${endStreamId}` : undefined;
      if (terminalKey !== undefined && this.seenTerminalKeys.has(terminalKey)) {
        return { cursor: frame.cursor, epoch: frame.epoch, events };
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
        return { cursor: frame.cursor, epoch: frame.epoch, events };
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
      return { cursor: frame.cursor, epoch: frame.epoch, events };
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
    return { cursor: frame.cursor, epoch: frame.epoch, events };
  }
}
