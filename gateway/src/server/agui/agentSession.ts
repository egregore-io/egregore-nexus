// Lane B: Agent Session pipeline.
//
// `observeAgentSession(sessionName, deps)` renders the captured session stream from
// the durable store projection (`agent.update` → AG-UI via `acpToAguiEvents`).
// It is the non-post arm used by `/agent`, extracted here so Lane B is
// structurally isolated from Lane A. It NEVER reads or renders
// `message.created` — that is Lane A's domain.
//
// Turn-end: the `agent.update` `turn_end` marker ONLY (not `message.created`).
// A `message.created` event is silently ignored — neither rendered nor used as
// a turn-end signal. `user_input` DOES render here — it is either direct operator
// input or the daemon's session-visible projection of a bus/steer delivery.
import { EventEncoder } from "@ag-ui/encoder";
import type { BaseEvent } from "@ag-ui/client";
import type { WsEvent } from "@shared/types";
import {
  acpToAguiEvents,
  closeRun,
  materializedTurnProvenance,
  newBracket,
  type AgentUpdateEvent,
  type AguiBracket,
} from "@server/agui/mapAgentUpdate";
import {
  buildSseStream,
  extractStreamEventId,
  extractTurnEndError,
  rememberBoundedKey,
  runStarted,
  runFinished,
  runError,
  nextRunId,
  agentSessionThreadId,
} from "@server/agui/_sseCore";
import type { RunDeps, SseEncoder } from "@server/agui/_sseCore";

const acceptAll = (_ev: WsEvent): boolean => true;

/** Lane B turn-end: the `agent.update` `turn_end` marker ONLY. */
const agentUpdateTurnEnd = (ev: WsEvent): boolean =>
  ev.type === "agent.update" && ev.kind === "turn_end";

const isAgentUpdate = (ev: WsEvent): ev is AgentUpdateEvent =>
  ev.type === "agent.update";

/** A renderable agent update (everything except the pure `turn_end` lifecycle marker). */
const isRenderableUpdate = (ev: WsEvent): ev is AgentUpdateEvent =>
  isAgentUpdate(ev) && ev.kind !== "turn_end";

/**
 * Out-of-band lifecycle/metadata updates that emit CUSTOM frames without
 * starting a turn. Opening a RUN_STARTED for these when no turn is active
 * leaves an unclosed run (false "Working" state) after turn completion or
 * daemon restart/revive. `commands` with `status === "unresolved_text_pairing"`
 * is a materialized turn record and still opens a run.
 */
const isNonTurnOpeningUpdate = (ev: AgentUpdateEvent): boolean => {
  if (ev.kind === "delivery_status" || ev.kind === "compaction") return true;
  if (ev.kind === "commands") {
    const data = ev.data as Record<string, unknown> | undefined;
    return data?.status !== "unresolved_text_pairing";
  }
  return false;
};

/**
 * Derive the SAME turn id the daemon materializer will assign this turn
 * (`turn_<sessionId>_<firstStreamEventId>`), so the live run and its later
 * history replay share one runId and replay is idempotent for id-keyed
 * consumers. Prefers real materialized turn provenance when carried by the
 * materialized relay (e.g. when a leading `commands` update preceded the first
 * visible message block), falling back to an earlier leading non-turn
 * `streamEventId` or the event's own `streamEventId`.
 */
const deriveTurnRunId = (
  ev: AgentUpdateEvent,
  leadingStreamId?: number,
): string | null => {
  const provenance = materializedTurnProvenance(ev);
  if (provenance?.turnId) return provenance.turnId;
  const id =
    provenance?.firstStreamEventId ??
    leadingStreamId ??
    extractStreamEventId(ev.data);
  if (id === undefined || !ev.sessionId) return null;
  return `turn_${ev.sessionId}_${id}`;
};

function errorStream(encoder: SseEncoder, message: string): ReadableStream<Uint8Array> {
  const textEncoder = new TextEncoder();
  return new ReadableStream<Uint8Array>({
    start(controller) {
      const event: BaseEvent = runError(message);
      controller.enqueue(textEncoder.encode(encoder.encodeSSE(event)));
      controller.close();
    },
  });
}

/**
 * WATCH a target's agent session stream as an AG-UI run stream — Lane B only.
 *
 * Emits compact materialized history first when supplied by the route, then maps
 * live `agent.update` events to AG-UI frames, wrapping EACH observed turn in its
 * own RUN_STARTED…RUN_FINISHED with a fresh bracket. The live run is opened
 * lazily on the first renderable update (a `turn_end` marker with no prior
 * content does NOT emit an empty RUN_STARTED).
 *
 * Raw `message.created` events are silently ignored — Lane B never acts on Lane A
 * signals directly. When bus/steer input should be visible in the session transcript, the daemon
 * mirrors it as `agent.update:user_input` before harness injection.
 */
export function observeAgentSession(
  sessionName: string,
  deps: RunDeps = {},
): ReadableStream<Uint8Array> {
  const encoder = deps.encoder ?? new EventEncoder();
  const createRelay = deps.createRelay;
  if (!createRelay) {
    return errorStream(
      encoder,
      "agent session observe requires a store-backed session relay",
    );
  }
  const matchEvent = deps.matchEvent ?? acceptAll;
  const isTurnEnd = deps.isTurnEnd ?? agentUpdateTurnEnd;
  const threadId = agentSessionThreadId(sessionName);
  const initialEvents = deps.initialEvents ?? [];

  let bracket: AguiBracket = newBracket();
  let runOpen = false;
  let runId = "";
  let pendingLeadingStreamId: number | undefined = undefined;
  const seenTerminalStreamIds = new Set<number>();

  return buildSseStream({
    encoder,
    createRelay,
    initial: initialEvents,
    tolerateRelayError: true,
    heartbeatIntervalMs: deps.heartbeatIntervalMs,
    onEvent: (ev, emit) => {
      // Lane B purity: message.created is NEVER acted upon here.
      if (ev.type === "message.created") return false;

      if (!matchEvent(ev)) return false;

      // Open the run lazily only on real turn content that emits AG-UI frames;
      // out-of-band status/commands/compaction updates and suppressed/empty
      // updates emit (if non-empty) without opening an unclosed RUN_STARTED.
      if (isRenderableUpdate(ev)) {
        const candidateBracket = runOpen ? bracket : newBracket();
        const out = acpToAguiEvents(ev, candidateBracket);
        if (!runOpen) {
          const opensRun =
            !isNonTurnOpeningUpdate(ev) && out.events.length > 0;
          if (!opensRun) {
            const leadingId =
              materializedTurnProvenance(ev)?.firstStreamEventId ??
              extractStreamEventId(ev.data);
            if (pendingLeadingStreamId === undefined && leadingId !== undefined) {
              pendingLeadingStreamId = leadingId;
            }
            if (out.events.length > 0) emit(out.events);
          } else {
            const provenance = materializedTurnProvenance(ev);
            const startStreamId =
              provenance?.firstStreamEventId ??
              pendingLeadingStreamId ??
              extractStreamEventId(ev.data);
            runOpen = true;
            runId = deriveTurnRunId(ev, pendingLeadingStreamId) ?? nextRunId();
            pendingLeadingStreamId = undefined;
            bracket = out.bracket;
            emit([
              runStarted(
                threadId,
                runId,
                startStreamId !== undefined ? { streamEventId: startStreamId } : undefined,
              ),
              ...out.events,
            ]);
          }
        } else {
          bracket = out.bracket;
          if (out.events.length > 0) emit(out.events);
        }
      }
      if (isTurnEnd(ev)) {
        const turnErr = isAgentUpdate(ev) ? extractTurnEndError(ev.data) : null;
        const endStreamId =
          turnErr?.streamEventId ?? (isAgentUpdate(ev) ? extractStreamEventId(ev.data) : undefined);
        if (endStreamId !== undefined && seenTerminalStreamIds.has(endStreamId)) {
          return false;
        }
        if (turnErr) {
          if (endStreamId !== undefined) rememberBoundedKey(seenTerminalStreamIds, endStreamId);
          if (!runOpen) {
            const provenance = isAgentUpdate(ev) ? materializedTurnProvenance(ev) : undefined;
            const startStreamId =
              provenance?.firstStreamEventId ?? pendingLeadingStreamId ?? endStreamId;
            // Zero-output error turn: assign runId BEFORE emitting RUN_STARTED and RUN_ERROR.
            runId =
              (isAgentUpdate(ev) ? deriveTurnRunId(ev, pendingLeadingStreamId) : null) ??
              nextRunId();
            pendingLeadingStreamId = undefined;
            bracket = newBracket();
            emit([
              runStarted(
                threadId,
                runId,
                startStreamId !== undefined ? { streamEventId: startStreamId } : undefined,
              ),
              runError(turnErr.message, {
                threadId,
                runId,
                ...(turnErr.streamEventId !== undefined
                  ? { streamEventId: turnErr.streamEventId }
                  : {}),
                ...(turnErr.code !== undefined ? { code: turnErr.code } : {}),
              }),
            ]);
          } else {
            pendingLeadingStreamId = undefined;
            emit([
              ...closeRun(bracket),
              runError(turnErr.message, {
                threadId,
                runId,
                ...(turnErr.streamEventId !== undefined
                  ? { streamEventId: turnErr.streamEventId }
                  : {}),
                ...(turnErr.code !== undefined ? { code: turnErr.code } : {}),
              }),
            ]);
            runOpen = false;
          }
        } else {
          pendingLeadingStreamId = undefined;
          if (runOpen) {
            if (endStreamId !== undefined) rememberBoundedKey(seenTerminalStreamIds, endStreamId);
            emit([
              ...closeRun(bracket),
              runFinished(
                threadId,
                runId,
                endStreamId !== undefined ? { streamEventId: endStreamId } : undefined,
              ),
            ]);
            runOpen = false; // the next turn opens a fresh run.
          }
        }
      }
      return false; // observe follows the target forever; never END here.
    },
  });
}
