export interface TransportOptions {
  authorize?(call: unknown, capabilities: readonly string[]): boolean;
  readonly operator?: boolean;
  readonly signal?: AbortSignal;
  /** Rechecked synchronously at dispatch and before delivering each reply. */
  current?(): boolean;
}
export interface Transport {
  write(message: Uint8Array, options?: TransportOptions): Promise<Uint8Array>;
  listen(message: Uint8Array, options?: TransportOptions): AsyncIterable<Uint8Array>;
}
export class Nexus {
  private constructor();
  static connect(options?: {
    nexusHome?: string;
    timeoutMs?: number;
    /** Sign each frame and nested live action using the same enrolled peer. */
    desktopProof?: (action: string, target: unknown, daemonBootId: string) => Promise<object>;
  }): Promise<{
    readonly daemonBootId: string;
    readonly capabilities: readonly string[];
    readonly nodeId: string | null;
    readonly transport: Transport;
  }>;
}
