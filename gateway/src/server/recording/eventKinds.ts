import { AgentUpdateKind } from "@shared/types";

export type RecordingEventKindShape =
  | "text"
  | "tool_call"
  | "plan"
  | "commands"
  | "compaction"
  | "readonly_freeform";

export interface RecordingEventKindSpec {
  readonly shape: RecordingEventKindShape;
  readonly editableFields: readonly string[];
  readonly allowedInInput: boolean;
  readonly readonly: boolean;
}

/**
 * Canonical recording event-kind registry (T-1657).
 *
 * Mirrors `core/crates/nexus-contracts/contracts/recording_event_kinds.v1.json`.
 * Typed against `AgentUpdateKind` from `contracts.gen.ts` so TypeScript fails to
 * compile if a new `AgentUpdateKind` variant is added without registering it here,
 * and verified against the JSON contract + Python copies by `eventKindsContract.test.ts`.
 */
export const RECORDING_EVENT_KIND_SPECS: Readonly<Record<AgentUpdateKind, RecordingEventKindSpec>> = Object.freeze({
  [AgentUpdateKind.Text]: Object.freeze({
    shape: "text",
    editableFields: Object.freeze(["text"]),
    allowedInInput: true,
    readonly: false,
  }),
  [AgentUpdateKind.Thinking]: Object.freeze({
    shape: "text",
    editableFields: Object.freeze(["text"]),
    allowedInInput: false,
    readonly: false,
  }),
  [AgentUpdateKind.UserInput]: Object.freeze({
    shape: "text",
    editableFields: Object.freeze(["text"]),
    allowedInInput: false,
    readonly: false,
  }),
  [AgentUpdateKind.ToolCall]: Object.freeze({
    shape: "tool_call",
    editableFields: Object.freeze(["title", "input", "output"]),
    allowedInInput: false,
    readonly: false,
  }),
  [AgentUpdateKind.Plan]: Object.freeze({
    shape: "plan",
    editableFields: Object.freeze(["text", "entries"]),
    allowedInInput: false,
    readonly: false,
  }),
  [AgentUpdateKind.Commands]: Object.freeze({
    shape: "commands",
    editableFields: Object.freeze([]),
    allowedInInput: false,
    readonly: false,
  }),
  [AgentUpdateKind.TurnEnd]: Object.freeze({
    shape: "readonly_freeform",
    editableFields: Object.freeze([]),
    allowedInInput: false,
    readonly: true,
  }),
  [AgentUpdateKind.Compaction]: Object.freeze({
    shape: "compaction",
    editableFields: Object.freeze([]),
    allowedInInput: false,
    readonly: true,
  }),
  [AgentUpdateKind.DeliveryStatus]: Object.freeze({
    shape: "readonly_freeform",
    editableFields: Object.freeze([]),
    allowedInInput: false,
    readonly: true,
  }),
});

export const RECORDING_EVENT_KINDS: readonly AgentUpdateKind[] = Object.freeze(
  Object.keys(RECORDING_EVENT_KIND_SPECS) as AgentUpdateKind[],
);

export const ALLOWED_EVENT_KINDS: ReadonlySet<string> = new Set<string>(RECORDING_EVENT_KINDS);

export function getRecordingEventKindSpec(kind: unknown): RecordingEventKindSpec | undefined {
  if (typeof kind !== "string" || !Object.hasOwn(RECORDING_EVENT_KIND_SPECS, kind)) {
    return undefined;
  }
  return RECORDING_EVENT_KIND_SPECS[kind as AgentUpdateKind];
}
