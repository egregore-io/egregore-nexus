import type { HeaderSource } from '../formats/format.mjs';

export declare const SUPPORTED_ENCODINGS: readonly ['gzip', 'x-gzip', 'deflate', 'br', 'zstd'];

export interface CodecOptions {
  maxOutputLength?: number;
}

export interface StreamDecoder {
  readonly encoding: string;
  readonly known: boolean;
  push(bytes: Uint8Array, number?: number): Promise<void>;
  end(number?: number): Promise<void>;
  destroy?(): void;
}

export declare function normalizeEncoding(contentEncoding?: string): string;

export declare function createStreamDecoder(
  contentEncoding: string | undefined,
  onPiece: (bytes: Uint8Array, number: number) => void,
  options?: CodecOptions,
): StreamDecoder;

export declare function decodeBody(
  body: Uint8Array | string,
  contentEncoding?: string,
  options?: CodecOptions,
): Uint8Array;

export declare function encodeBody(
  plain: Uint8Array | string | unknown,
  contentEncoding?: string,
): Uint8Array;

export declare function encodeModifiedRequest(
  plainBody: Uint8Array | string | unknown,
  headers?: HeaderSource,
): { body: Uint8Array; headers: HeaderSource };
