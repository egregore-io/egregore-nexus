import type { PartialCaller } from '../shape/events.mjs';
import type { HeaderSource } from '../formats/format.mjs';
import type { Nexus, Refusal } from './listen.mjs';

export interface RawStartRecord {
  kind: 'start';
  number: number;
  exchangeId: string;
  bindingId?: string;
  ts?: number;
  method?: string;
  path: string;
  query?: string;
  headers?: HeaderSource;
  caller?: PartialCaller;
}

export interface RawRequestPieceRecord {
  kind: 'request_piece';
  number: number;
  exchangeId: string;
  bindingId?: string;
  ts?: number;
  data: string | Uint8Array;
}

export interface RawResponseHeadRecord {
  kind: 'response_head';
  number: number;
  exchangeId: string;
  bindingId?: string;
  ts?: number;
  status: number;
  headers?: HeaderSource;
}

export interface RawResponsePieceRecord {
  kind: 'response_piece';
  number: number;
  exchangeId: string;
  bindingId?: string;
  ts?: number;
  data: string | Uint8Array;
}

export interface RawEndRecord {
  kind: 'end';
  number: number;
  exchangeId: string;
  bindingId?: string;
  ts?: number;
  ok?: boolean;
  status?: number;
  reason?: string;
}

export interface RawGapRecord {
  kind: 'gap';
  oldestAvailable: number;
  requestedAfter: number;
}

export type RawProxyRecord =
  | RawStartRecord
  | RawRequestPieceRecord
  | RawResponseHeadRecord
  | RawResponsePieceRecord
  | RawEndRecord
  | RawGapRecord;

export interface RawStreamConsumerOptions {
  after?: number;
  resolveCaller?: (info: {
    exchangeId: string;
    bindingId?: string;
    path?: string;
    headers?: HeaderSource;
  }) => PartialCaller | undefined;
  onGap?: (gap: RawGapRecord) => void;
  stop?: (exchangeId: string, refusal: Refusal) => void;
}

export interface RawStreamConsumer {
  readonly lastNumber: number;
  feedRecord(record: RawProxyRecord): void;
  feedChunk(chunk: string | Uint8Array): void;
  end(): void;
  consume(stream: AsyncIterable<string | Uint8Array>, signal?: AbortSignal): Promise<void>;
}

export interface BodyDecoder {
  push(bytes: Uint8Array): Uint8Array;
  end(): Uint8Array;
}

export interface NdjsonParser {
  push(chunk: string | Uint8Array): unknown[];
  end(): unknown[];
}

export declare function createBodyDecoder(contentEncoding?: string): BodyDecoder;
export declare function createNdjsonParser(): NdjsonParser;
export declare function createRawStreamConsumer(
  nexus: Nexus,
  options?: RawStreamConsumerOptions,
): RawStreamConsumer;
