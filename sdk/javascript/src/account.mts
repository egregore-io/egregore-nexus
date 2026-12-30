import { NexusObject, type Answer, type ObjectBinding } from '../src/object.mjs';

type Data = Record<string, unknown>;
const record = (v: unknown): v is Data => !!v && typeof v === 'object' && !Array.isArray(v);
const exact = (v: unknown, ...keys: string[]): v is Data =>
  record(v) && Object.keys(v).length === keys.length && keys.every(k => Object.hasOwn(v, k));
const text = (v: unknown): v is string => typeof v === 'string' && !!v.trim() && v.length <= 1024;
const nullableText = (v: unknown): string | null => {
  if (v === null || v === undefined) return null;
  if (typeof v !== 'string') throw new TypeError('Expected string or null');
  const trimmed = v.trim();
  return trimmed ? trimmed : null;
};

export type AccountRecord = Readonly<Data & { id: string }>;

export interface AccountListResult {
  readonly accounts: readonly AccountRecord[];
  readonly providerAvailable: boolean;
  readonly canRemove: boolean;
}

export interface AgentProxyState {
  readonly agentId: string;
  readonly proxyUrl: string | null;
  readonly effectiveProxyUrl: string | null;
  readonly inheritedFromAccountId: string | null;
}

export interface AccountLoginStartInput {
  readonly harness: string;
  readonly label?: string;
  readonly accountId?: string;
  readonly proxyUrl?: string | null;
  readonly preferDeviceCode?: boolean;
}

function decodeAccountRow(value: unknown, expectedId?: string): AccountRecord {
  if (!record(value) || !text(value.id)) {
    throw new TypeError('Invalid account payload');
  }
  const id = value.id.trim();
  if (expectedId !== undefined && id !== expectedId) {
    throw new TypeError('Account identity mismatch');
  }
  return Object.freeze({ ...value, id });
}

function decodeWrappedAccount(value: unknown, expectedId?: string): AccountRecord {
  if (!record(value)) throw new TypeError('Invalid account wrapper');
  return decodeAccountRow(value.account, expectedId);
}

function decodeAccountList(value: unknown): AccountListResult {
  if (
    !record(value) ||
    !Array.isArray(value.accounts) ||
    typeof value.providerAvailable !== 'boolean' ||
    typeof value.canRemove !== 'boolean'
  ) {
    throw new TypeError('Invalid accounts.list payload');
  }
  return Object.freeze({
    accounts: Object.freeze(value.accounts.map(row => decodeAccountRow(row))),
    providerAvailable: value.providerAvailable,
    canRemove: value.canRemove,
  });
}

function decodeAgentProxy(expectedAgentId: string, value: unknown): AgentProxyState {
  if (!record(value) || !text(value.agentId) || value.agentId.trim() !== expectedAgentId) {
    throw new TypeError('Invalid accounts.proxy.get payload');
  }
  return Object.freeze({
    agentId: expectedAgentId,
    proxyUrl: nullableText(value.proxyUrl),
    effectiveProxyUrl: nullableText(value.effectiveProxyUrl),
    inheritedFromAccountId: nullableText(value.inheritedFromAccountId),
  });
}

function decodeObject(value: unknown): Readonly<Data> {
  if (!record(value)) throw new TypeError('Expected object response');
  return Object.freeze({ ...value });
}

export class Account extends NexusObject {
  static readonly listMethod = 'accounts.list';
  static readonly getMethod = 'accounts.get';
  static readonly removalMethod = 'accounts.removal';
  static readonly loginHarnessesMethod = 'accounts.login.harnesses';
  static readonly loginStatusMethod = 'accounts.login.status';
  static readonly proxyGetMethod = 'accounts.proxy.get';

  static readonly renameMethod = 'accounts.rename';
  static readonly pauseMethod = 'accounts.pause';
  static readonly resumeMethod = 'accounts.resume';
  static readonly refreshUsageMethod = 'accounts.usage.refresh';
  static readonly removeMethod = 'accounts.remove';
  static readonly proxySetMethod = 'accounts.proxy.set';
  static readonly attachMethod = 'accounts.attach';
  static readonly detachMethod = 'accounts.detach';
  static readonly loginStartMethod = 'accounts.login.start';
  static readonly loginCancelMethod = 'accounts.login.cancel';

  constructor(binding: ObjectBinding, snapshot: { id: string }) {
    if (!text(snapshot.id)) throw new TypeError('Missing account id');
    super(binding, snapshot.id.trim());
    Object.freeze(this);
  }

  static list(binding: ObjectBinding): Promise<Answer<AccountListResult>> {
    return new Account(binding, { id: binding.daemonBootId }).call(
      Account.listMethod,
      {},
      decodeAccountList,
      { query: true },
    );
  }

  static get(binding: ObjectBinding, id: string): Promise<Answer<AccountRecord>> {
    const account = new Account(binding, { id });
    return account.call(Account.getMethod, { id: account.id }, v => decodeWrappedAccount(v, account.id), {
      query: true,
    });
  }

  removalPlan(): Promise<Answer<Readonly<Data>>> {
    return this.call(Account.removalMethod, { id: this.id }, decodeObject, { query: true });
  }

  static loginHarnesses(binding: ObjectBinding): Promise<Answer<readonly Readonly<Data>[]>> {
    return new Account(binding, { id: binding.daemonBootId }).call(
      Account.loginHarnessesMethod,
      {},
      value => {
        if (!record(value) || !Array.isArray(value.harnesses) || !value.harnesses.every(record)) {
          throw new TypeError('Invalid accounts.login.harnesses payload');
        }
        return Object.freeze(value.harnesses.map(item => Object.freeze({ ...item })));
      },
      { query: true },
    );
  }

  static loginStatus(binding: ObjectBinding, loginId: string): Promise<Answer<Readonly<Data>>> {
    return new Account(binding, { id: binding.daemonBootId }).call(
      Account.loginStatusMethod,
      { loginId },
      decodeObject,
      { query: true },
    );
  }

  static agentProxy(binding: ObjectBinding, agentId: string): Promise<Answer<AgentProxyState>> {
    if (!text(agentId)) throw new TypeError('Missing agent id');
    const cleanAgentId = agentId.trim();
    return new Account(binding, { id: binding.daemonBootId }).call(
      Account.proxyGetMethod,
      { agentId: cleanAgentId },
      value => decodeAgentProxy(cleanAgentId, value),
      { query: true },
    );
  }

  rename(label: string, callId?: string): Promise<Answer<AccountRecord>> {
    return this.call(Account.renameMethod, { id: this.id, label }, v => decodeWrappedAccount(v, this.id), { callId });
  }

  pause(callId?: string): Promise<Answer<AccountRecord>> {
    return this.call(Account.pauseMethod, { id: this.id }, v => decodeWrappedAccount(v, this.id), { callId });
  }

  resume(callId?: string): Promise<Answer<AccountRecord>> {
    return this.call(Account.resumeMethod, { id: this.id }, v => decodeWrappedAccount(v, this.id), { callId });
  }

  refreshUsage(callId?: string): Promise<Answer<AccountRecord>> {
    return this.call(
      Account.refreshUsageMethod,
      { id: this.id },
      v => decodeWrappedAccount(v, this.id),
      { callId },
    );
  }

  remove(revision: string, callId?: string): Promise<Answer<Readonly<Data>>> {
    return this.call(Account.removeMethod, { id: this.id, revision }, decodeObject, { callId });
  }

  setProxy(proxyUrl: string | null, callId?: string): Promise<Answer<AccountRecord>> {
    return this.call(
      Account.proxySetMethod,
      { id: this.id, proxyUrl: proxyUrl === null ? null : proxyUrl.trim() || null },
      v => decodeWrappedAccount(v, this.id),
      { callId },
    );
  }

  attachToAgent(agentId: string, options?: { replace?: boolean; callId?: string }): Promise<Answer<Readonly<Data>>> {
    const params: Record<string, unknown> = { agentId, accountId: this.id };
    if (options?.replace === true) params.replace = true;
    return this.call(Account.attachMethod, params, decodeObject, { callId: options?.callId });
  }

  static attachOwnLogin(
    binding: ObjectBinding,
    agentId: string,
    harness?: string,
    callId?: string,
  ): Promise<Answer<Readonly<Data>>> {
    const params: Record<string, unknown> = { agentId, own: true };
    if (harness !== undefined) params.harness = harness;
    return new Account(binding, { id: binding.daemonBootId }).call(
      Account.attachMethod,
      params,
      decodeObject,
      { callId },
    );
  }

  static detachFromAgent(
    binding: ObjectBinding,
    agentId: string,
    harness: string,
    callId?: string,
  ): Promise<Answer<Readonly<Data>>> {
    return new Account(binding, { id: binding.daemonBootId }).call(
      Account.detachMethod,
      { agentId, harness },
      decodeObject,
      { callId },
    );
  }

  static startLogin(
    binding: ObjectBinding,
    input: AccountLoginStartInput,
    callId?: string,
  ): Promise<Answer<Readonly<Data>>> {
    const params: Record<string, unknown> = { harness: input.harness };
    if (input.label !== undefined) params.label = input.label;
    if (input.accountId !== undefined) params.accountId = input.accountId;
    if (input.proxyUrl !== undefined) params.proxyUrl = input.proxyUrl;
    if (input.preferDeviceCode === true) params.preferDeviceCode = true;
    return new Account(binding, { id: binding.daemonBootId }).call(
      Account.loginStartMethod,
      params,
      decodeObject,
      { callId },
    );
  }

  static cancelLogin(
    binding: ObjectBinding,
    loginId: string,
    callId?: string,
  ): Promise<Answer<Readonly<Data>>> {
    return new Account(binding, { id: binding.daemonBootId }).call(
      Account.loginCancelMethod,
      { loginId },
      decodeObject,
      { callId },
    );
  }
}

function hasOnlyKeys(obj: Data, allowed: readonly string[]): boolean {
  const allowedSet = new Set(allowed);
  return Object.keys(obj).every(k => allowedSet.has(k));
}

export function permitsAccount(call: unknown): boolean {
  if (!exact(call, 'mode', 'method', 'params') || call.mode !== 'query') return false;
  if (call.method === Account.listMethod || call.method === Account.loginHarnessesMethod) {
    return exact(call.params);
  }
  if (call.method === Account.getMethod || call.method === Account.removalMethod) {
    return exact(call.params, 'id') && text(call.params.id);
  }
  if (call.method === Account.loginStatusMethod) {
    return exact(call.params, 'loginId') && text(call.params.loginId);
  }
  if (call.method === Account.proxyGetMethod) {
    return exact(call.params, 'agentId') && text(call.params.agentId);
  }
  if (call.method !== 'live.command' || !exact(call.params, 'callId', 'method', 'params') || !text(call.params.callId)) {
    return false;
  }
  const innerMethod = call.params.method;
  const p = call.params.params;
  if (!record(p)) return false;

  if (innerMethod === Account.renameMethod) {
    return exact(p, 'id', 'label') && text(p.id) && text(p.label);
  }
  if (
    innerMethod === Account.pauseMethod ||
    innerMethod === Account.resumeMethod ||
    innerMethod === Account.refreshUsageMethod
  ) {
    return exact(p, 'id') && text(p.id);
  }
  if (innerMethod === Account.removeMethod) {
    return exact(p, 'id', 'revision') && text(p.id) && text(p.revision);
  }
  if (innerMethod === Account.proxySetMethod) {
    return exact(p, 'id', 'proxyUrl') && text(p.id) && (p.proxyUrl === null || text(p.proxyUrl));
  }
  if (innerMethod === Account.attachMethod) {
    if (!hasOnlyKeys(p, ['agentId', 'accountId', 'own', 'harness', 'replace']) || !text(p.agentId)) return false;
    if (p.own === true) {
      return p.accountId === undefined && p.replace === undefined && (p.harness === undefined || text(p.harness));
    }
    return (
      p.own === undefined &&
      p.harness === undefined &&
      text(p.accountId) &&
      (p.replace === undefined || typeof p.replace === 'boolean')
    );
  }
  if (innerMethod === Account.detachMethod) {
    return exact(p, 'agentId', 'harness') && text(p.agentId) && text(p.harness);
  }
  if (innerMethod === Account.loginStartMethod) {
    if (!hasOnlyKeys(p, ['harness', 'label', 'accountId', 'proxyUrl', 'preferDeviceCode']) || !text(p.harness)) {
      return false;
    }
    return (
      (p.label === undefined || text(p.label)) &&
      (p.accountId === undefined || text(p.accountId)) &&
      (p.proxyUrl === undefined || p.proxyUrl === null || text(p.proxyUrl)) &&
      (p.preferDeviceCode === undefined || typeof p.preferDeviceCode === 'boolean')
    );
  }
  if (innerMethod === Account.loginCancelMethod) {
    return exact(p, 'loginId') && text(p.loginId);
  }
  return false;
}
