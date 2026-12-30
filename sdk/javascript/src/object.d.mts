import type { Transport } from './connection.mjs';

export type Completion<T> =
  | { state: 'done'; callId: string; value: T }
  | { state: 'refused'; callId: string; reason: string }
  | { state: 'unknown'; callId: string };

export type Answer<T> =
  | { state: 'accepted'; callId: string; completion: Promise<Completion<T>> }
  | { state: 'not_reached'; callId: string }
  | Completion<T>;

export interface ObjectBinding {
  readonly completionTimeoutMs?: number;
  readonly daemonBootId: string;
  observe(callId: string, receive: (event: unknown) => void): () => void;
  readonly transport: Pick<Transport, 'write'>;
  readonly capabilities: Iterable<string>;
  readonly signal: AbortSignal;
  current(): boolean;
}

export class Refusal extends Error {}

export abstract class NexusObject {
  protected call<T>(method: string, params: Record<string, unknown>, decode: (value: unknown) => T,
    options?: { query?: boolean; command?: boolean; callId?: string; capability?: string; allowBlank?: readonly string[] }): Promise<Answer<T>>;
  isCurrent(): boolean;
  protected constructor(binding: ObjectBinding, id: string);
  readonly id: string;
}
