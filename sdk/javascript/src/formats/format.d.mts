import type { Bare } from '../shape/events.mjs';
export { safeJson, createStreamFramer, type FramedPayload, type StreamFramer } from '../shape/sse.mjs';

export interface FormatConfigEntry {
  pathSuffixes: string[];
  pathPatterns: string[];
}

export interface FormatConfig {
  formats: Record<string, FormatConfigEntry>;
  statusErrorKinds: Record<string, string>;
}

export declare const FORMAT_CONFIG: Readonly<FormatConfig>;

export type HeaderSource =
  | Headers
  | Record<string, string | number | readonly string[] | undefined>
  | readonly (readonly [string, string])[];

export interface FormatReader {
  (payload: unknown): Bare[];
  end?: () => Bare[];
}

export interface Format {
  name: string;
  speaks(path: string): boolean;
  reader(): FormatReader;
  limitsFromHeaders?(headers: HeaderSource, nowMs?: number): Bare[];
  refuse(reason: string, status?: number): { status: number; body: unknown };
}

export declare function matchesFormatPath(formatName: string, path: string, config?: FormatConfig): boolean;
export declare function headerValue(headers: HeaderSource | undefined, name: string): string | undefined;
export declare function finiteNumber(raw: unknown): number | undefined;
export declare function parseRetryAfterMs(headers: HeaderSource | undefined, nowMs?: number): number | undefined;
export declare function errorKindFromStatus(status: number, config?: FormatConfig): string | undefined;
