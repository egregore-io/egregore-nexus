export type IdentityKind = 'person' | 'agent' | 'thread' | 'group' | 'topic';
export const IDENTITY_KINDS: readonly IdentityKind[];

/** The computer an identity lives on. `id` is stable; `name` is only its label here. */
export interface IdentityNode { readonly id?: string; readonly name: string; readonly local: boolean }

/** The way to one identity. Plain JSON: keep it whole and pass it back. */
export interface Route {
  readonly id: string;
  readonly kind: IdentityKind;
  readonly name: string;
  readonly node: IdentityNode;
}
export interface NotCheckedNode extends IdentityNode { readonly reason: 'unreachable' | 'person_id_not_shared' }

export type Resolution =
  | { status: 'found'; route: Route; notChecked: NotCheckedNode[] }
  | { status: 'ambiguous'; choices: Route[]; notChecked: NotCheckedNode[] }
  | { status: 'not_found'; notChecked: NotCheckedNode[] };

export interface IdentityFilter { kind?: IdentityKind; node?: string | IdentityNode; signal?: AbortSignal }

export type IdentityErrorCode =
  | 'operator_identity_missing' | 'operator_identity_ambiguous'
  | 'caller_identity_missing' | 'caller_identity_ambiguous'
  | 'unsupported' | 'bad_response';
export class IdentityError extends Error {
  constructor(code: IdentityErrorCode, message: string, options?: ErrorOptions);
  readonly code: IdentityErrorCode;
}

export class Identities implements AsyncIterable<Route> {
  constructor(request: GatewayRequest);
  list(filter?: IdentityFilter): Promise<Route[]>;
  [Symbol.asyncIterator](): AsyncGenerator<Route>;
  resolve(name: string, filter?: IdentityFilter): Promise<Resolution>;
  resolve(target: { id: string; kind?: IdentityKind; node?: string | IdentityNode }, options?: { signal?: AbortSignal }): Promise<Resolution>;
  whoAmI(options?: { signal?: AbortSignal }): Promise<Route>;
  operator(options?: { signal?: AbortSignal }): Promise<Route>;
}

export interface RouteSendOptions { metadata?: Record<string, unknown>; idempotencyKey?: string; signal?: AbortSignal }
export interface RouteReceipt { messageId: string; queued?: boolean; deliveryStatus?: string; waitingReason?: string }
export interface SendCommand { argv: string[]; stdin: true }

/** One authenticated request to `<gateway>/api/v1<path>`, resolving to parsed JSON. */
export type GatewayRequest = (
  method: 'GET' | 'POST', path: string,
  options: { query?: Record<string, string>; body?: unknown; signal?: AbortSignal },
) => Promise<unknown>;

export interface BoundIdentities {
  readonly identities: Identities;
  send(route: Route, text: string, options?: RouteSendOptions): Promise<RouteReceipt>;
  sendCommand(route: Route, options?: { forAgent?: Route }): Promise<SendCommand>;
}
export function bindIdentities(request: GatewayRequest): BoundIdentities;
