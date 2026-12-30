export declare const UNKNOWN: 'unknown';

export declare class UnsupportedStopError extends Error {
  constructor(message?: string);
}

export declare const EVENT_KINDS: readonly [
  'message',
  'text',
  'thinking',
  'toolCall',
  'usage',
  'limit',
  'error',
  'unknown',
];

export interface Caller {
  agent: string;
  session: string;
  program: string;
  model: string;
  login: string;
  labels: Record<string, string>;
}

export interface PartialCaller {
  agent?: string;
  session?: string;
  program?: string;
  model?: string;
  login?: string;
  labels?: Record<string, string>;
}

export interface LimitWindow {
  window: string;
  usedPercent: number | null;
  resetsAtUnixSec: number | null;
  status: string | null;
  windowSeconds?: number;
  remainingRequests?: number | null;
  remainingTokens?: number | null;
}

export interface CommonEvent {
  agent: string;
  session: string;
  number: number;
  caller: Caller;
  original: unknown;
  label(name: string): string | undefined;
}

export type MessageEvent = CommonEvent & {
  kind: 'message';
  role: string;
  text: string;
  id?: string;
  model?: string;
};

export type TextEvent = CommonEvent & {
  kind: 'text';
  value: string;
};

export type ThinkingEvent = CommonEvent & {
  kind: 'thinking';
  value: string;
};

export type ToolCallEvent = CommonEvent & {
  kind: 'toolCall';
  id: string;
  tool: string;
  input: unknown;
  stop(reason: string): void;
};

export type UsageEvent = CommonEvent & {
  kind: 'usage';
  input: number;
  output: number;
  cached: number;
  cacheWrite?: number;
  model?: string;
};

export type LimitEvent = CommonEvent & {
  kind: 'limit';
  windows: LimitWindow[];
  retryAfterMs?: number;
};

export type ErrorEvent = CommonEvent & {
  kind: 'error';
  reason: string;
  status?: number;
  errorKind?: string;
};

export type UnknownEvent = CommonEvent & {
  kind: 'unknown';
};

export type Event =
  | MessageEvent
  | TextEvent
  | ThinkingEvent
  | ToolCallEvent
  | UsageEvent
  | LimitEvent
  | ErrorEvent
  | UnknownEvent;

export type Kind = Event['kind'];

export type Bare =
  | { kind: 'message'; role: string; text: string; id?: string; model?: string }
  | { kind: 'text' | 'thinking'; value: string }
  | { kind: 'toolCall'; id: string; tool: string; input: unknown }
  | { kind: 'usage'; input: number; output: number; cached: number; cacheWrite?: number; model?: string }
  | { kind: 'limit'; windows: LimitWindow[]; retryAfterMs?: number }
  | { kind: 'error'; reason: string; status?: number; errorKind?: string }
  | { kind: 'unknown' };

export interface EventMeta {
  number?: number;
  caller?: PartialCaller;
  extraLabels?: Record<string, string>;
  original: unknown;
  stop?: (reason: string) => void;
}

export declare function normalizeCaller(
  caller?: PartialCaller,
  extraLabels?: Record<string, string>,
): Caller;

export declare function makeEvent(bare: Bare, meta: EventMeta): Event;
