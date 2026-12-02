export type Json = null | boolean | number | string | Json[] | { [key: string]: Json };
export interface RequestOptions { signal?: AbortSignal }
export interface Binding { agentId: string; runtimeId: string; sessionId: string }
export interface AcpState { version: 1; binding: Binding; backend: 'acp' | 'headed' | 'unsupported'; revision: number; initialize: Record<string, Json> | null; session: Record<string, Json> | null; methods: string[] }
export interface Models { version: 1; binding: Binding; configOptions: Json[]; selectors: Json[]; configured: Json[]; methods: string[]; availability: 'available' | 'unsupported'; reason: string | null }
export class GatewayError extends Error { statusCode: number }
export class ProtocolError extends Error {}
export class AcpError extends Error { code: number; data?: Json }
export class Client {
  constructor(gateway: string, token: string, options?: { fetch?: typeof globalThis.fetch });
  readonly sessions: { bind(agentId: string, sessionId: string): { acp: SessionAcp } };
  readonly agents: { bind(agentId: string, expectedSessionId: string): { readonly acp: { connect(options?: AcpConnectOptions): Promise<AcpChannel> } } };
  /** Fences synchronously, aborts HTTP waits, and joins owned duplex transports. Never rejects. */
  close(): Promise<void>;
}

/** Every decoded protocol number retains its original token; no implicit Number coercion. */
export class JsonNumber {
  constructor(raw: string);
  readonly raw: string;
  asSafeInteger(): number;
  toJSON(): never;
}
export type LosslessJson = null | boolean | string | JsonNumber | readonly LosslessJson[] | LosslessObject;
export interface LosslessObject { readonly [key: string]: LosslessJson }
/** Numbers supplied here must be safe integers; use JsonNumber for all other numeric values. */
export type AcpInput = null | boolean | string | number | JsonNumber | readonly AcpInput[] | { readonly [key: string]: AcpInput };
export interface AcpWireMessage {
  readonly raw: string;
  readonly value: LosslessObject;
  readonly kind: 'request' | 'notification' | 'response';
  readonly method?: string;
  readonly idKey?: string;
}
export class AcpProtocolError extends Error {}
export class AcpChannelError extends Error {}
export class AcpRemoteError extends Error {
  readonly code: number;
  readonly response: AcpWireMessage;
  readonly remoteMessage: string;
  readonly hasData: boolean;
  readonly data: LosslessJson | undefined;
}
export function parseAcpJson(raw: string | Uint8Array): LosslessJson;
export function parseAcpMessage(raw: string | Uint8Array): AcpWireMessage;
export function stringifyAcpJson(value: AcpInput): string;
export interface AcpCallbackContext { readonly signal: AbortSignal }
export type AcpCallbackHandler = (request: AcpWireMessage, context: AcpCallbackContext) => AcpInput | PromiseLike<AcpInput>;
export interface AcpPermissionOption extends LosslessObject { readonly optionId: string; readonly name: string; readonly kind: string }
export interface AcpPermissionRequest extends AcpWireMessage {
  readonly value: LosslessObject & { readonly params: LosslessObject & { readonly options: readonly AcpPermissionOption[] } };
}
export type AcpPermissionResult = { outcome: { outcome: 'cancelled' } | { outcome: 'selected'; optionId: string } };
export type AcpPermissionHandler = (request: AcpPermissionRequest, context: AcpCallbackContext) => AcpPermissionResult | PromiseLike<AcpPermissionResult>;
export interface AcpConnectOptions extends RequestOptions {
  intent?: 'initial-launch-authentication';
  onPermission?: AcpPermissionHandler;
  callbacks?: Readonly<Record<string, AcpCallbackHandler>>;
  /** Opening only, 1..60000 ms; never a prompt-result deadline. */
  handshakeTimeoutMs?: number;
}
export interface AcpInitializeOptions extends RequestOptions { clientCapabilities?: AcpInput; clientInfo?: AcpInput }
export interface AcpInitializeResult extends LosslessObject { readonly protocolVersion: JsonNumber }
export interface AcpPromptResult extends LosslessObject { readonly stopReason: 'end_turn' | 'max_tokens' | 'max_turn_requests' | 'refusal' | 'cancelled' }
export interface AcpPrimarySession {
  readonly sessionId: 'primary';
  prompt(content: readonly AcpInput[], options?: RequestOptions): Promise<AcpPromptResult>;
  /** Explicit native notification; successful write is not cancellation evidence. */
  cancel(options?: RequestOptions): Promise<void>;
  /** `_nexus/session/send_queued_now`. One request, never retried; a refusal or unadvertised method rejects with AcpRemoteError. */
  sendQueuedNow(options?: RequestOptions): Promise<NexusControlOutcome>;
  /** `_nexus/session/background_task`. Offered only when advertised; see nexusExtensions(). */
  backgroundTask(options?: RequestOptions): Promise<NexusControlOutcome>;
  /** `_nexus/session/queue/snapshot`: Core's durable queue for this session. Numbers stay JsonNumber. */
  queueSnapshot(options?: RequestOptions): Promise<LosslessObject>;
  /** `_nexus/session/queue/mutate`. A revision conflict rejects with AcpRemoteError code -32000 and leaves the channel open. */
  queueMutate(mutation: NexusQueueMutation, options?: RequestOptions): Promise<LosslessObject>;
}
export type NexusControlOutcome = LosslessObject & ({ readonly outcome: 'sent' } | { readonly outcome: 'not_sent'; readonly reason: string });
export interface NexusQueueMutation {
  action: 'cancel' | 'edit' | 'reorder' | 'redirect_now';
  /** Caller-chosen idempotency label; must be nonempty. */
  clientMutationId: string;
  commandId?: string;
  expectedRevision?: number;
  text?: string;
  commandIds?: readonly string[];
  expectedRevisions?: readonly { commandId: string; revision: number }[];
}
export const NEXUS_SESSION_METHODS: Readonly<{
  sendQueuedNow: '_nexus/session/send_queued_now'; backgroundTask: '_nexus/session/background_task';
  reception: '_nexus/session/reception'; requestSettled: '_nexus/session/request_settled';
  queueSnapshot: '_nexus/session/queue/snapshot'; queueMutate: '_nexus/session/queue/mutate';
}>;
/** Extension methods advertised in `initialize` `_meta.nexus.extensions`; `[]` when absent. */
export function nexusExtensions(initializeResult: LosslessJson): readonly string[];
export interface NexusReceptionEvent {
  readonly type: 'reception'; readonly sessionId: string;
  /** `terminal_received`, then `api_accepted`; later stages may be added. */
  readonly stage: string;
  /** Present on `terminal_received`: `submitted`, `native_queued` or `written`. */
  readonly admission: string | undefined;
  readonly hasRequestId: boolean;
  /** The JSON-RPC id of the `session/prompt` this fact belongs to. */
  readonly requestId: LosslessJson | undefined;
}
export interface NexusRequestSettledEvent {
  readonly type: 'request_settled'; readonly sessionId: string; readonly requestId: string;
  readonly state: string; readonly resolvedBy: string;
}
/** Classify a frame from `updates()`; `undefined` for anything that is not a Nexus session fact. */
export function nexusSessionEvent(frame: AcpWireMessage): NexusReceptionEvent | NexusRequestSettledEvent | undefined;
export class AcpChannel {
  readonly intent: 'initial-launch-authentication' | undefined;
  private constructor();
  static connect(gateway: string, token: string, agentId: string, expectedSessionId: string, options?: AcpConnectOptions): Promise<AcpChannel>;
  readonly closed: Promise<void>;
  readonly limits: Readonly<{ maxFrameBytes: number; retainedBytesPerDirection: number; retainedFramesPerDirection: number; maxOutstandingRequests: number; maxCallbacks: number }>;
  requestRaw(raw: string | Uint8Array, options?: RequestOptions): Promise<AcpWireMessage>;
  notifyRaw(raw: string | Uint8Array, options?: RequestOptions): Promise<void>;
  request(method: string, params: AcpInput, options?: RequestOptions): Promise<LosslessJson>;
  initialize(options?: AcpInitializeOptions): Promise<AcpInitializeResult>;
  /** Local view of the already-attached primary; no new RPC, session creation or launch. */
  attachExisting(): AcpPrimarySession;
  registerCallback(method: string, handler: AcpCallbackHandler): () => void;
  updates(): AsyncIterableIterator<AcpWireMessage>;
  /** Never rejects; joins only SDK-owned work/socket, not foreign callback code or native work. */
  close(): Promise<void>;
}
export class SessionAcp {
  state(options?: RequestOptions): Promise<AcpState>;
  models(options?: RequestOptions): Promise<Models>;
  initialize(options?: RequestOptions): Promise<Record<string, Json>>;
  setConfigOption(configId: string, value: string | boolean, options?: RequestOptions): Promise<{ configOptions: Json[] }>;
  setMode(modeId: string, options?: RequestOptions): Promise<Record<string, Json>>;
  cancel(options?: RequestOptions): Promise<void>;
}
