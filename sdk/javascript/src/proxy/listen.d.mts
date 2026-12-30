import type {
  ErrorEvent,
  Event,
  Kind,
  PartialCaller,
  ProxyAvailabilityRequirements,
  ProxyAvailabilityStatus,
  ProxyUnavailableReason,
  ToolCallEvent,
} from '../shape/events.mjs';
import type { Format, HeaderSource } from '../formats/format.mjs';
import type { HarnessTable } from '../harnesses/index.mjs';

export {
  EVENT_KINDS,
  PROXY_UNAVAILABLE_REASONS,
  ProxyNotAvailable,
  UNKNOWN,
  UnsupportedStopError,
  classifyProxyAvailability,
  makeEvent,
  normalizeCaller,
  type Bare,
  type Caller,
  type CommonEvent,
  type ErrorEvent,
  type Event,
  type EventMeta,
  type EventSource,
  type Kind,
  type LimitEvent,
  type LimitWindow,
  type MessageEvent,
  type PartialCaller,
  type ProxyAvailabilityRequirements,
  type ProxyAvailabilityStatus,
  type ProxyUnavailableReason,
  type TextEvent,
  type ThinkingEvent,
  type ToolCallEvent,
  type UnknownEvent,
  type UsageEvent,
} from '../shape/events.mjs';
export { createStreamFramer, safeJson, type FramedPayload, type StreamFramer } from '../shape/sse.mjs';
export type { Format, FormatConfig, FormatReader, HeaderSource } from '../formats/format.mjs';
export { anthropic } from '../formats/anthropic/index.mjs';
export { openai } from '../formats/openai/index.mjs';
export { google } from '../formats/google/index.mjs';
export {
  DEFAULT_HARNESSES,
  findHarnessTools,
  toolHasRole,
  type HarnessTable,
  type HarnessTools,
} from '../harnesses/index.mjs';

export declare const DEFAULT_FORMATS: readonly Format[];

export type EventMap = {
  [K in Kind]: Extract<Event, { kind: K }>;
} & {
  subagentStart: ToolCallEvent;
  shellCall: ToolCallEvent;
  editCall: ToolCallEvent;
};

export interface Refusal {
  status: number;
  body: unknown;
}

export interface ExchangeOptions {
  path: string;
  caller?: PartialCaller;
  source?: EventSource;
  stop?: (refusal: Refusal) => void;
}

export interface BeginMeta {
  status?: number;
  headers?: HeaderSource;
  requestBody?: unknown;
}

export interface ExchangeHandle {
  (number: number, payload: unknown): void;
  begin(number: number, meta?: BeginMeta): void;
  piece(number: number, chunk: unknown): void;
  end(number: number): void;
  label(name: string, value: string): ExchangeHandle;
}

export interface RawStreamFrame {
  kind: 'begin' | 'piece' | 'end';
  exchangeId?: string;
  number: number;
  path?: string;
  caller?: PartialCaller;
  status?: number;
  headers?: HeaderSource;
  requestBody?: unknown;
  chunk?: unknown;
  payload?: unknown;
  stop?: (refusal: Refusal) => void;
}

export interface NexusOptions {
  formats?: Format[];
  harnesses?: HarnessTable;
  labels?: Record<string, string>;
  proxyStatus?: ProxyAvailabilityStatus | (() => ProxyAvailabilityStatus | null | undefined);
  checkProxy?: () => Promise<ProxyAvailabilityStatus | null | undefined>;
  onPathChange?: (change: { path: EventSource; reason: ProxyUnavailableReason | null }) => void;
  onLog?: (entry: Record<string, unknown>) => void;
}

export interface NexusProxyHooks {
  assertAvailable(requirements?: ProxyAvailabilityRequirements): void;
  checkAvailability(requirements?: ProxyAvailabilityRequirements): Promise<void>;
  onRequest(run: (ctx: unknown) => unknown): NexusProxyHooks;
  onResponse(run: (ctx: unknown) => unknown): NexusProxyHooks;
  modify(run: (ctx: unknown) => unknown): NexusProxyHooks;
  stop(run: (ctx: unknown) => unknown): NexusProxyHooks;
}

export interface ScopedListener {
  on<N extends keyof EventMap>(name: N, run: (event: EventMap[N]) => void): ScopedListener;
}

export declare class Nexus {
  readonly path: EventSource;
  readonly proxy: NexusProxyHooks;
  constructor(options?: NexusOptions);
  setProxyStatus(
    status: ProxyAvailabilityStatus | (() => ProxyAvailabilityStatus | null | undefined) | undefined,
  ): void;
  assertProxyAvailable(requirements?: ProxyAvailabilityRequirements): void;
  checkProxyAvailability(requirements?: ProxyAvailabilityRequirements): Promise<void>;
  runProxyHooks(kind: 'request' | 'response' | 'modify' | 'stop', ctx: unknown): Promise<unknown>;
  reportProxyUnavailable(
    errorOrReason: ProxyNotAvailable | ProxyUnavailableReason,
    options?: { agent?: string; detail?: string; cause?: unknown },
  ): ErrorEvent;
  emitReported(bare: Bare, meta?: EventMeta): Event;
  on<N extends keyof EventMap>(name: N, run: (event: EventMap[N]) => void): this;
  for(program: string): ScopedListener;
  label(name: string, value: string): this;
  exchange(ex: ExchangeOptions): ExchangeHandle;
  feed(frame: RawStreamFrame): void;
}

export * from './raw-stream.mjs';
export * from '../shape/codec.mjs';
