import type { BoundIdentities, Identities } from './identities.mjs';
export * from './identities.mjs';
export type Json = null | boolean | number | string | Json[] | { [key: string]: Json };
export interface RequestOptions { signal?: AbortSignal }
export interface Binding { agentId: string; runtimeId: string; sessionId: string }
export interface AcpState { version: 1; binding: Binding; backend: 'acp' | 'headed' | 'unsupported'; revision: number; initialize: Record<string, Json> | null; session: Record<string, Json> | null; methods: string[] }
export interface Models { version: 1; binding: Binding; configOptions: Json[]; selectors: Json[]; configured: Json[]; methods: string[]; availability: 'available' | 'unsupported'; reason: string | null }
export class GatewayError extends Error { statusCode: number; code?: string; remoteMessage?: string; static fromBody(statusCode: number, body: unknown): GatewayError }
export class ProtocolError extends Error {}
/** The Gateway was not reached or missed the 35 s deadline; a send may still have been accepted. Not retried. */
export class TransportError extends Error {}
export class AcpError extends Error { code: number; data?: Json }
export class Client {
  constructor(gateway: string, token: string, options?: { fetch?: typeof globalThis.fetch });
  readonly sessions: { bind(agentId: string, sessionId: string): { acp: SessionAcp } };
  /** Harness side: agent/runtime reads, launch and lifecycle, plus ACP to one exact session. */
  readonly agents: Agents;
  /** Typed bus calls through `/api/v1`; `close()` aborts calls in flight. */
  readonly messaging: Messaging;
  readonly bus: Bus;
  readonly jobs: Jobs;
  readonly notifications: Notifications;
  /** Who exists, which identity a name means, who the caller and the operator are. */
  readonly identities: Identities;
  /** Send to exactly the identity a route leads to. */
  readonly send: BoundIdentities['send'];
  /** The command an agent runs later to send its own message to a route. */
  readonly sendCommand: BoundIdentities['sendCommand'];
  /** MCP through the Gateway: call tools (/api/mcp) and provide tools (/api/v1/mcp/providers). */
  readonly mcp: Mcp;
  /** Fences synchronously, aborts HTTP waits, and joins owned duplex transports. Never rejects. */
  close(): Promise<void>;
}

export interface BusSendOptions extends RequestOptions {
  ttlMs?: number; contentType?: string; idempotencyKey?: string; headers?: Record<string, Json>;
}
export type BusResponse = Record<string, Json>;
/** Opaque bus. A successful send is admission, not a consumer acknowledgement. */
export class Bus {
  private constructor();
  register(name: string, options?: RequestOptions & { ttlMs?: number }): Promise<BusResponse>;
  create(channel: string, channelType: 'normal' | 'ephemeral', options?: RequestOptions): Promise<BusResponse>;
  subscribe(name: string, channel: string, options?: RequestOptions & { group?: string }): Promise<BusResponse>;
  send(to: string, payload: Uint8Array, options?: BusSendOptions): Promise<BusResponse>;
  publish(channel: string, payload: Uint8Array, options?: BusSendOptions & { key?: string }): Promise<BusResponse>;
  receive(name: string | undefined, options?: RequestOptions & {
    leaseMs?: number; limit?: number; channel?: string; cursor?: number;
  }): Promise<BusResponse & { deliveries: BusResponse[] }>;
  ack(name: string, options: RequestOptions & ({ ids: string[]; cursor?: never } | { cursor: number; ids?: never })): Promise<BusResponse>;
  nack(name: string, ids: string[], options?: RequestOptions): Promise<BusResponse>;
  dlq(name: string, action: 'list' | 'peek' | 'requeue' | 'discard' | 'expire',
      options?: RequestOptions & { ids?: string[]; all?: boolean; limit?: number; cursor?: number }): Promise<BusResponse>;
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

export type JsonObject = { [key: string]: Json };
export interface SendOptions extends RequestOptions {
  summary?: string;
  mention?: readonly string[];
  /** Set it when the caller may retry a send whose outcome is unknown. */
  idempotencyKey?: string;
}
export interface SendAck extends JsonObject { messageId: string }
/** `before` pages backward, `after` forward; `afterRowid` and `waitMs` (0..30000) require `after`.
 * `afterRowid` breaks ties between messages with the same timestamp and `waitMs` long-polls for the next one.
 * Both are passed through as given; a Gateway read path that does not support one ignores it. */
export type HistoryOptions = RequestOptions & { limit?: number } & (
  | { before?: number | bigint | string; after?: undefined; afterRowid?: undefined; waitMs?: undefined }
  | { before?: undefined; after: number | bigint | string; afterRowid?: number; waitMs?: number });
export interface ThreadRoster extends JsonObject { members: Json[] }
/** Gateway `/api/v1` messaging. Every call is one request, never retried; argument errors throw TypeError before sending,
 * non-2xx throws GatewayError, a wrong response shape throws ProtocolError. */
export class Messaging {
  private constructor();
  post(thread: string, body: string, options?: SendOptions): Promise<SendAck>;
  dm(name: string, body: string, options?: SendOptions): Promise<SendAck>;
  dmById(agentId: string, body: string, options?: SendOptions): Promise<SendAck>;
  publish(topic: string, body: string, options?: SendOptions): Promise<SendAck>;
  reply(body: string, options?: SendOptions): Promise<SendAck>;
  read(messageId: string, options?: RequestOptions): Promise<JsonObject>;
  threadHistory(thread: string, options?: HistoryOptions): Promise<JsonObject[]>;
  dmHistory(name: string, options?: HistoryOptions): Promise<JsonObject[]>;
  threads(options?: RequestOptions): Promise<JsonObject[]>;
  createThread(name: string, options?: RequestOptions & { members?: readonly string[] }): Promise<Json>;
  threadMembers(thread: string, options?: RequestOptions): Promise<ThreadRoster>;
  addMember(thread: string, member: string, options?: RequestOptions): Promise<Json>;
  removeMember(thread: string, member: string, options?: RequestOptions): Promise<Json>;
  join(thread: string, options?: RequestOptions): Promise<Json>;
  leave(thread: string, options?: RequestOptions): Promise<Json>;
  members(options?: RequestOptions & { includeOffline?: boolean }): Promise<JsonObject[]>;
  whoami(options?: RequestOptions): Promise<JsonObject>;
}
export type AutoReplyMode = 'off' | 'humans' | 'all';
export const AUTO_REPLY_MODES: readonly AutoReplyMode[];
export interface AgentRuntime extends JsonObject { runtimeId: string }
/** `GET /agents/:id`: the durable agent (agentId, name, disabled, and when present defaultHarness, tier,
 * autoReply, activeRuntime) plus its runtimes, stopped ones included. */
export interface AgentShow extends JsonObject { agent: JsonObject & { agentId: string; name: string; disabled: boolean }; runtimes: AgentRuntime[] }
/** `{agentId, runtimes}` for one agent, `{runtimes}` for the fleet. */
export interface RuntimeList { agentId?: string; runtimes: AgentRuntime[]; [key: string]: Json | undefined }
export interface LaunchOptions extends RequestOptions {
  name?: string; cwd?: string; headless?: boolean; initialPrompt?: string; autoReply?: AutoReplyMode;
}
export interface LaunchAck extends JsonObject { sessionId: string }
export interface LifecycleOptions extends RequestOptions {
  /** Exact id (1..256, no spaces, slashes or controls); set it when the caller may retry. */
  idempotencyKey?: string;
}
/** Durable command receipt returned as soon as the lifecycle command is queued. */
export interface LifecycleReceipt extends JsonObject { commandId: string; status: string; createdAt: number; revision: number; seq: number; sessionId: string }
export type LifecyclePhase = 'queued' | 'stopping' | 'resuming' | 'stopped' | 'resumed' | 'failed' | 'cancelled' | 'unknown';
export interface LifecycleStatus {
  [key: string]: Json | undefined;
  commandId: string; agentId: string; sessionId: string; action: 'stop' | 'restart' | 'resume' | 'recover'; phase: LifecyclePhase;
  /** Typed failure reason: busy, draft_present, subagents, approval_pending, not_running, wait_timed_out. */
  reason?: string; revision: number;
}
/** Gateway `/api/v1` agents (harness side). Every REST call is one request, never retried; argument errors throw
 * TypeError before sending, non-2xx throws GatewayError, a wrong response shape throws ProtocolError.
 * Prompting, cancelling and permissions are ACP: `acp()` and `config()`. */
export class Agents {
  private constructor();
  get(agentId: string, options?: RequestOptions): Promise<AgentShow>;
  runtimes(options?: RequestOptions & { agentId?: string; includeStopped?: boolean }): Promise<RuntimeList>;
  launch(kind: string, options?: LaunchOptions): Promise<LaunchAck>;
  stop(agentId: string, sessionId: string, options?: LifecycleOptions): Promise<LifecycleReceipt>;
  restart(agentId: string, sessionId: string, options?: LifecycleOptions): Promise<LifecycleReceipt>;
  resume(agentId: string, sessionId: string, options?: LifecycleOptions): Promise<LifecycleReceipt>;
  recoverySnapshot(agentId: string, sessionId: string, options?: RequestOptions): Promise<RecoverySnapshot>;
  recover(agentId: string, sessionId: string, options: LifecycleOptions & { expectedRevision: number }): Promise<LifecycleReceipt>;
  memorySettings(agentId: string, options?: RequestOptions): Promise<AgentMemorySettings>;
  setMemorySettings(agentId: string, settings: AgentMemoryOverride, options?: RequestOptions): Promise<AgentMemorySettings>;
  lifecycleStatus(agentId: string, commandId: string, sessionId: string, options?: RequestOptions): Promise<LifecycleStatus>;
  /** Native ACP configuration of one exact session; sends nothing until called. */
  config(agentId: string, sessionId: string): SessionAcp;
  /** The owned ACP duplex channel to one exact running session; `client.close()` closes it. */
  acp(agentId: string, expectedSessionId: string, options?: AcpConnectOptions): Promise<AcpChannel>;
  bind(agentId: string, expectedSessionId: string): { readonly acp: { connect(options?: AcpConnectOptions): Promise<AcpChannel> } };
}
export interface RecoverySnapshot extends JsonObject {
  agentId: string; sessionId: string; revision: number;
  desired: 'running' | 'operator_stopped' | 'unmanaged'; status: 'running' | 'exited' | 'unverified'; resumable: boolean;
}
export interface AgentMemoryOverride {
  mode?: 'inherit' | 'custom' | 'none'; memoryHigh?: string | null; memoryMax?: string | null;
  tasksMax?: number | null; agyGoMemLimit?: string | null; env?: Record<string, string>;
}
export interface AgentMemorySettings {
  agentId: string; override: AgentMemoryOverride | null; effective: JsonObject; global: JsonObject;
  applyPolicy: 'next_natural_restart'; appliesToNewLaunchesOnly: true;
}
/** One tool as MCP tools/list describes it. */
export interface McpTool {
  name: string;
  title?: string;
  description: string;
  inputSchema: { [key: string]: Json };
  outputSchema?: { [key: string]: Json };
  annotations?: { readOnlyHint?: boolean; destructiveHint?: boolean; idempotentHint?: boolean; openWorldHint?: boolean };
  [key: string]: Json | undefined;
}
/** MCP CallToolResult. A tool that ran and failed has isError: true. */
export interface McpCallResult {
  content: Json[];
  isError?: boolean;
  structuredContent?: Json;
  [key: string]: Json | undefined;
}
export interface McpCallOptions extends RequestOptions { idempotencyKey?: string }
/** The Gateway answered with a JSON-RPC error (unknown tool, bad arguments, provider offline...). */
export class McpError extends Error { readonly code: number; readonly remoteMessage: string; readonly data?: Json }
/** A provider request in serve() was refused in a way registering again cannot fix. */
export class McpProviderError extends GatewayError { readonly code?: string; readonly remoteMessage?: string }
/** The hub-verified identity of whoever called a tool; never taken from tool arguments. */
export interface McpCaller {
  agentId: string; sessionId: string; incarnationId: string; name: string; project: string; role: string;
  origin: 'local' | 'remote'; node: string;
  [key: string]: Json | undefined;
}
/** The second argument of every tool handler. serve() refuses an invocation without a caller
 * object, an integer deadline or a registration id instead of running the handler. */
export interface McpToolContext {
  readonly caller: McpCaller;
  readonly requestId: string;
  readonly toolId: string;
  readonly providerId: string;
  readonly registrationId: string;
  /** Wall-clock epoch ms; the handler's result is no longer awaited after it. */
  readonly deadlineAtMs: number;
  readonly timeoutMs?: number;
  readonly idempotencyKey?: string;
  readonly mcpSessionId?: string;
  /** Aborted when the deadline passes or serve() stops. A handler that ignores it keeps its
   * concurrency slot for at most 5 s more, then runs on unobserved. */
  readonly signal: AbortSignal;
}
/** A string is text content; a plain object is structuredContent plus its JSON text; an object
 * with a `content` array passes through; null/undefined is no content; other JSON is JSON text. */
export type McpToolReturn = Json | McpCallResult | undefined;
export type McpToolHandler = (args: { [key: string]: Json }, ctx: McpToolContext) => McpToolReturn | Promise<McpToolReturn>;
export interface McpToolOptions {
  description?: string;
  /** Defaults to { type: 'object' }. */
  inputSchema?: { [key: string]: Json };
  outputSchema?: { [key: string]: Json };
  effect?: 'read' | 'write' | 'destructive' | 'admin';
  title?: string;
  annotations?: McpTool['annotations'];
  /** At most 60000. */
  timeoutMs?: number;
}
export interface McpServeOptions {
  /** Aborting it stops serve(), which resolves after at most 5 s for handlers plus the DELETE. */
  signal?: AbortSignal;
  displayName?: string;
  version?: string;
  /** 1..300, default 30; the lease is renewed every leaseTtlSec / 3 seconds. */
  leaseTtlSec?: number;
  /** Invocations running at once, default 8; a handler ignoring ctx.signal holds its slot at most 5 s past its deadline. */
  concurrency?: number;
}
export class Mcp {
  private constructor();
  /** Every tool the caller may list; follows nextCursor. The Gateway's MCP access list decides
   * list and call separately: call() of a listed tool may still return an isError result
   * `not allowed to call <name>`. */
  tools(options?: RequestOptions): Promise<McpTool[]>;
  /** Call one tool by wire name; throws McpError when the Gateway refuses the call. */
  call(name: string, args?: { [key: string]: Json } | null, options?: McpCallOptions): Promise<McpCallResult>;
  /** Declare a tool for serve(); callers see it as `<providerId>__<name>`. */
  tool(name: string, options: McpToolOptions, handler: McpToolHandler): this;
  tool(name: string, handler: McpToolHandler): this;
  /** Publish the declared tools and answer calls until `signal` aborts or the client closes.
   * Needs the Gateway's MCP provide right for `providerId` (by default only operators have it).
   * Transient registration failures are retried with 1-30 s backoff for about 5 minutes. */
  serve(providerId: string, options?: McpServeOptions): Promise<void>;
}

// ── IM Adapter SDK (transport protocol v2) ──
export const TRANSPORT_PROTOCOL_VERSION: 2;
export const TRANSPORT_MAX_FRAME_BYTES: 65536;
export type ImDeliveryOutcome =
  | { readonly kind: 'receipt'; readonly externalMessageId: string }
  | { readonly kind: 'retry'; readonly reason: string; readonly retryAfterMs?: number }
  | { readonly kind: 'uncertain'; readonly reason: string }
  | { readonly kind: 'reject'; readonly reason: string };
export function imReceipt(externalMessageId: string): ImDeliveryOutcome;
export function imRetry(reason: string, retryAfterMs?: number): ImDeliveryOutcome;
export function imUncertain(reason: string): ImDeliveryOutcome;
export function imReject(reason: string): ImDeliveryOutcome;
export interface ImAdapterContext {
  readonly account: Readonly<Record<string, unknown>> | null;
  readonly config: Readonly<Record<string, unknown>>;
  readonly credentials: Readonly<Record<string, string>>;
  readonly since: number;
  readonly generation: unknown;
  setHealth(state: 'connecting' | 'ready' | 'degraded' | 'needs_auth' | 'stopped', opts?: { reason?: string; self?: Record<string, unknown> }): void;
  emitMessage(msg: {
    ingressId: string;
    external: { userId: string; displayName?: string };
    chatId: string;
    text: string;
    roomKind?: 'channel' | 'group' | 'dm';
    threadRef?: string;
    sentAt?: number;
    mentionsSelf?: boolean;
  }): void;
  log(level: string, message: string): void;
}
export interface ImAdapterHandlers {
  connect?: (ctx: ImAdapterContext) => unknown;
  send?: (delivery: Readonly<Record<string, unknown>>, ctx: ImAdapterContext) => ImDeliveryOutcome | string | Promise<ImDeliveryOutcome | string>;
  rooms?: (ctx: ImAdapterContext) => unknown[] | Promise<unknown[]>;
  members?: (room: string, ctx: ImAdapterContext) => unknown[] | Promise<unknown[]>;
  ensureRoom?: (threadName: string, ctx: ImAdapterContext) => string | Promise<string>;
}
export class ImAdapter {
  constructor(handlers?: ImAdapterHandlers, io?: { input?: NodeJS.ReadableStream; output?: NodeJS.WritableStream });
  run(): Promise<void>;
  stop(): Promise<void>;
}
export function createImAdapter(handlers?: ImAdapterHandlers, io?: { input?: NodeJS.ReadableStream; output?: NodeJS.WritableStream }): ImAdapter;

// ── Declarative SDK Hooks (layers x tiers + explicit blocking hooks) ──
export type HookLayer = 'bus' | 'tool_calls' | 'model_traffic';
export type HookTier = 'observe' | 'annotate' | 'alter' | 'block';
export type HookBlockLevel = 'local' | 'proxy';
export type HookOnFailure = 'fail_open' | 'fail_closed';
export type KnownHarness = 'claude' | 'codex' | 'antigravity' | 'opencode' | 'hermes' | 'pi';
export const HOOK_LAYERS: readonly HookLayer[];
export const HOOK_TIERS: readonly HookTier[];
export const BLOCK_LEVELS: readonly HookBlockLevel[];
export const ON_FAILURE_MODES: readonly HookOnFailure[];
export const KNOWN_HARNESSES: readonly KnownHarness[];
export const CAPABILITY_TABLE: Readonly<Record<KnownHarness, Readonly<Record<HookLayer, { readonly tiers: readonly HookTier[]; readonly block: readonly HookBlockLevel[] }>>>>;
export class UnsupportedHookCombinationError extends Error {}
export function getCapabilities(harness?: KnownHarness | null): Record<string, unknown>;
export function validateHookSpec(spec: {
  layer: HookLayer;
  tier: HookTier;
  block?: HookBlockLevel | null;
  harness?: KnownHarness | null;
  onFailure?: HookOnFailure | null;
}): HookOnFailure;
export function supportsHook(harness: KnownHarness, layer: HookLayer, tier: HookTier, block?: HookBlockLevel | null): boolean;
export const ModelTrafficDecision: {
  pass(): { readonly decision: 'pass'; readonly synthetic: false };
  annotate(metadata: Record<string, unknown>): { readonly decision: 'annotate'; readonly metadata: Readonly<Record<string, unknown>>; readonly synthetic: false };
  alterRequest(edits: readonly Record<string, unknown>[], opts?: { stripMarkers?: readonly string[] }): { readonly decision: 'edit'; readonly edits: readonly Readonly<Record<string, unknown>>[]; readonly stripMarkers: readonly string[]; readonly synthetic: false };
  blockApi(reasonCode: string, message?: string): { readonly decision: 'deny'; readonly reasonCode: string; readonly message: string; readonly synthetic: false };
  blockSynthetic(body: unknown, reasonCode?: string): { readonly decision: 'synthetic'; readonly reasonCode: string; readonly synthetic: true; readonly syntheticBody: unknown };
};
export interface HookRegistrationSpec {
  layer: HookLayer;
  tier: HookTier;
  block?: HookBlockLevel | null;
  harness?: KnownHarness | null;
  onFailure?: HookOnFailure | null;
  hookId?: string;
}
export interface HookRegistration {
  readonly hookId: string;
  readonly layer: HookLayer;
  readonly tier: HookTier;
  readonly block: HookBlockLevel | null;
  readonly harness: KnownHarness | null;
  readonly onFailure: HookOnFailure;
  readonly requiresApproval: boolean;
  readonly callback: (...args: unknown[]) => unknown;
}
export class HookRegistry {
  register(spec: HookRegistrationSpec, callback: (...args: unknown[]) => unknown): HookRegistration;
  list(layer?: HookLayer | null): HookRegistration[];
  clear(): void;
  exportManifest(): { schemaVersion: 1; hooks: Omit<HookRegistration, 'callback'>[]; capabilities: Record<string, unknown> };
}
export function registerHook(spec: HookRegistrationSpec, callback: (...args: unknown[]) => unknown, registry?: HookRegistry): HookRegistration;
export function busHook(spec: Omit<HookRegistrationSpec, 'layer'>, callback: (...args: unknown[]) => unknown, registry?: HookRegistry): HookRegistration;
export function toolHook(spec: Omit<HookRegistrationSpec, 'layer'>, callback: (...args: unknown[]) => unknown, registry?: HookRegistry): HookRegistration;
export function modelHook(spec: Omit<HookRegistrationSpec, 'layer'>, callback: (...args: unknown[]) => unknown, registry?: HookRegistry): HookRegistration;
export function exportHookManifest(registry?: HookRegistry): { schemaVersion: 1; hooks: Omit<HookRegistration, 'callback'>[]; capabilities: Record<string, unknown> };
export function createHookVerdictReceipt(input: {
  hookId: string;
  layer: HookLayer;
  tier: HookTier;
  block?: HookBlockLevel | null;
  decision: string;
  synthetic?: boolean;
  reasonCode?: string | null;
  metadata?: Record<string, unknown>;
}): Readonly<Record<string, unknown>>;
export class ProxyHookClient {
  constructor(controlUrl: string, controlKey: Buffer | Uint8Array, options?: { timeoutMs?: number });
  setTurnBoundary(params: { bindingId: string; runtimeId: string; incarnation: number; turnId: string; phase: 'start' | 'end' }): Promise<Record<string, unknown>>;
  queueTurnInjection(params: { editId: string; bindingId: string; turnId: string; content: string; scope?: 'turn' | 'once'; expiresAtMs?: number }): Promise<Record<string, unknown>>;
  getEditReceipt(params: { bindingId: string; turnId: string; editId: string }): Promise<Record<string, unknown>>;
}

export interface ScheduledJob {
  readonly id: string;
  readonly name: string;
  readonly kind: 'reminder';
  readonly target: string;
  readonly delivery: 'wake' | 'quiet';
  readonly message: string;
  readonly scheduleKind: 'interval' | 'daily' | 'weekly' | 'once';
  readonly intervalSecs?: number | null;
  readonly clockHour?: number | null;
  readonly clockMinute?: number | null;
  readonly weekdays: readonly string[];
  readonly runAtMs?: number | null;
  readonly timeZone: string;
  readonly misfirePolicy: 'skip' | 'run_once';
  readonly ownerActorId: string;
  readonly allowedActors: readonly string[];
  readonly enabled: boolean;
  readonly nextRunAtMs?: number | null;
  readonly lastRunAtMs?: number | null;
  readonly lastStatus?: string | null;
  readonly lastError?: string | null;
  readonly createdAtMs: number;
  readonly updatedAtMs: number;
}
export interface ScheduledJobRun {
  readonly id: string;
  readonly jobId: string;
  readonly scheduledForMs: number;
  readonly startedAtMs: number;
  readonly finishedAtMs: number;
  readonly status: 'ok' | 'failed' | 'skipped';
  readonly messageId?: string | null;
  readonly error?: string | null;
}
export interface CreateScheduledJobInput {
  name: string;
  target: string;
  message: string;
  delivery?: 'wake' | 'quiet';
  scheduleKind: 'interval' | 'daily' | 'weekly' | 'once';
  intervalSecs?: number;
  clockHour?: number;
  clockMinute?: number;
  weekdays?: string[];
  runAtMs?: number;
  timeZone?: string;
  misfirePolicy?: 'skip' | 'run_once';
  allowedActors?: string[];
  enabled?: boolean;
}
export class Jobs {
  list(options?: { signal?: AbortSignal }): Promise<ScheduledJob[]>;
  get(id: string, options?: { signal?: AbortSignal }): Promise<ScheduledJob | null>;
  create(input: CreateScheduledJobInput, options?: { signal?: AbortSignal }): Promise<ScheduledJob>;
  update(id: string, patch: Partial<CreateScheduledJobInput>, options?: { signal?: AbortSignal }): Promise<ScheduledJob>;
  delete(id: string, options?: { signal?: AbortSignal }): Promise<{ deleted: boolean; id: string }>;
  pause(id: string, options?: { signal?: AbortSignal }): Promise<ScheduledJob>;
  resume(id: string, options?: { signal?: AbortSignal }): Promise<ScheduledJob>;
  runNow(id: string, options?: { signal?: AbortSignal }): Promise<{ id: string; status: string }>;
  runs(id: string, options?: { limit?: number; signal?: AbortSignal }): Promise<ScheduledJobRun[]>;
}
export type NotificationTarget =
  | { kind: 'auto'; value: string }
  | { kind: 'agent'; agentId: string }
  | { kind: 'name'; name: string }
  | { kind: 'group'; group: string }
  | { kind: 'thread'; thread: string };
export interface NotificationSendInput {
  target: NotificationTarget;
  body: string;
  source?: string;
  idempotencyKey?: string;
}
export type NotificationFeedKind = 'notification' | 'delivery_failure';
export interface NotificationListOptions extends RequestOptions {
  limit?: number;
  before?: number;
}
export interface NotificationFeedOptions extends NotificationListOptions {
  agentId?: string;
  source?: string;
  kind?: NotificationFeedKind;
  needsAttention?: boolean;
}
export interface NotificationFeedCounts extends JsonObject {
  unread: number;
  needsAttention: number;
  byKind: { notification: number; delivery_failure: number };
}
export interface NotificationFeedResponse extends JsonObject {
  items: JsonObject[];
  nextBefore: number | null;
  hasMore: boolean;
  counts: NotificationFeedCounts;
}
/** Targeted notifications and notification feed over `/api/v1/notifications*`. Calls are never retried automatically. */
export class Notifications {
  private constructor();
  send(input: NotificationSendInput, options?: RequestOptions): Promise<JsonObject>;
  list(options?: NotificationListOptions): Promise<JsonObject[]>;
  feed(options?: NotificationFeedOptions): Promise<NotificationFeedResponse>;
  markRead(ids: readonly string[], options?: RequestOptions): Promise<JsonObject>;
}
import type { Nexus as LocalConnection } from './connection.mjs';
import { Nexus as ProxyListener } from './proxy/listen.mjs';

export declare class Nexus extends ProxyListener {
  static connect: typeof LocalConnection.connect;
}

export type { Transport } from './connection.mjs';
export { NexusObject, type Answer, type ObjectBinding } from './object.mjs';

export * from './proxy/listen.mjs';
