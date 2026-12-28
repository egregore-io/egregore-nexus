export interface HookRuleContext {
  projectId: string;
  toolId: string;
  actionDigest: string;
  provenance: "native_hook" | "native_acp";
  mcpServer?: string;
  mcpTool?: string;
}

export declare const HOOK_DECISIONS_UNAVAILABLE: Readonly<{
  status: 503;
  error: Readonly<{ code: "hook_decisions_unavailable"; message: string }>;
}>;

export interface HookDecisionsSubscribeHandlers {
  onSnapshot?: (frame: Record<string, unknown>) => void;
  onOpen?: (frame: Record<string, unknown>) => void;
  onSettled?: (frame: Record<string, unknown>) => void;
  /** The daemon service cannot be reached: the open requests are unknown, not empty. */
  onUnavailable?: (frame: Record<string, unknown>) => void;
}

export interface HookDecisionsSubscribeDefaults {
  agentId?: string;
  runtimeId?: string;
  resolveRuntime?: () => Promise<string | undefined>;
}

export interface HookDecisionsClientOptions {
  nexusHome?: string;
  endpointPath?: string;
  timeoutMs?: number;
  reconnectBaseMs?: number;
  reconnectMaxMs?: number;
  onGlobalChange?: () => void;
}

export interface HookDecisionsClient {
  subscribe(
    sessionId: string,
    handlers: HookDecisionsSubscribeHandlers,
    defaults?: HookDecisionsSubscribeDefaults,
  ): () => void;
  list(sessionId?: string): Promise<Record<string, unknown>[]>;
  /** True while the live subscription holds the daemon's current open requests. */
  isLive?(): boolean;
  /** Open requests of the live subscription; only meaningful while {@link isLive} is true. */
  listAllOpen?(): Record<string, unknown>[];
  respond(
    sessionId: string,
    requestId: string,
    body: unknown,
  ): Promise<{ status: number; body: unknown }>;
  close(): void;
}

export declare class HookDecisionsUnavailableError extends Error {
  code?: string;
  constructor(
    message?: string,
    options?: { code?: string; cause?: unknown },
  );
}

export declare function sanitizeRuleContext(
  value: unknown,
): HookRuleContext | undefined;

export declare function sanitizeHookRequestItem<T>(item: T): T;

export declare function createHookDecisionsClient(
  options?: HookDecisionsClientOptions,
): HookDecisionsClient;

export declare function getSharedHookDecisionsClient(): HookDecisionsClient;

export declare const sharedHookDecisionsClient: typeof getSharedHookDecisionsClient;

export declare function closeSharedHookDecisionsClient(): void;
