import type { Transport } from './connection.mjs';

export type Completion<T> =
  | { state: 'done'; callId: string; value: T }
  | { state: 'refused'; callId: string; reason: string }
  | { state: 'unknown'; callId: string };

export type Answer<T> =
  | { state: 'accepted'; callId: string; completion: Promise<Completion<T>> }
  | { state: 'not_reached'; callId: string }
  | Exclude<Completion<T>, { state: 'done' }>;

export interface ObjectBinding {
  readonly completionTimeoutMs?: number;
  readonly daemonBootId: string;
  observe(callId: string, receive: (event: unknown) => void): () => void;
  readonly transport: Pick<Transport, 'write'>;
  readonly capabilities: Iterable<string>;
  readonly signal: AbortSignal;
  current(): boolean;
}

export abstract class NexusObject {
  isCurrent(): boolean;
  protected constructor(binding: ObjectBinding, id: string);
  readonly id: string;
}
