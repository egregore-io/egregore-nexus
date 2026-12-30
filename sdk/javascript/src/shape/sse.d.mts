export interface FramedPayload {
  payload: unknown;
  original: unknown;
}

export interface StreamFramer {
  push(chunk: unknown): FramedPayload[];
  end(): FramedPayload[];
}

export declare function safeJson(text: string): unknown;
export declare function createStreamFramer(): StreamFramer;
