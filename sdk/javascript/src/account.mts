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

export type AccountLoginState = 'pending' | 'succeeded' | 'failed' | 'expired' | 'cancelled';
export type AccountLoginHarness = 'claude' | 'codex' | 'antigravity' | 'opencode' | 'hermes';
export type AccountLoginMode = 'browser' | 'device_code' | 'terminal';

export interface AccountLoginSnapshot {
  readonly loginId: string;
  readonly state: AccountLoginState;
  readonly harness: AccountLoginHarness;
  readonly mode: AccountLoginMode;
  readonly accountId: string;
  readonly expiresAt: string;
  readonly accountLabel?: string | null;
  readonly expectedHandle?: string | null;
  readonly account?: AccountRecord | null;
  readonly url?: string | null;
  readonly userCode?: string | null;
  readonly argv?: readonly string[] | null;
  readonly commandDisplay?: string | null;
  readonly error?: string | null;
}

const LOGIN_STATES = new Set<string>(['pending', 'succeeded', 'failed', 'expired', 'cancelled']);
const LOGIN_HARNESSES = new Set<string>(['claude', 'codex', 'antigravity', 'opencode', 'hermes']);
const LOGIN_MODES = new Set<string>(['browser', 'device_code', 'terminal']);

function canonicalLoginHarness(raw: string): AccountLoginHarness | null {
  const lower = raw.trim().toLowerCase();
  if (lower === 'claude' || lower === 'claude-code') return 'claude';
  if (lower === 'codex') return 'codex';
  if (lower === 'antigravity' || lower === 'agy') return 'antigravity';
  if (lower === 'opencode') return 'opencode';
  if (lower === 'hermes') return 'hermes';
  return null;
}

function decodeLoginUrl(value: unknown): string | null {
  if (value === null || value === undefined) return null;
  if (typeof value !== 'string') throw new TypeError('Invalid login url');
  const trimmed = value.trim();
  if (!trimmed || trimmed.length > 4096 || !/^https?:\/\//i.test(trimmed)) {
    throw new TypeError('Invalid login url');
  }
  let parsed: URL;
  try {
    parsed = new URL(trimmed);
  } catch {
    throw new TypeError('Invalid login url');
  }
  if ((parsed.protocol !== 'https:' && parsed.protocol !== 'http:') || !parsed.hostname) {
    throw new TypeError('Invalid login url');
  }
  return trimmed;
}

function decodeLoginSnapshot(
  value: unknown,
  expected: { loginId?: string; accountId?: string; harness?: AccountLoginHarness } = {},
): AccountLoginSnapshot {
  if (!record(value)) throw new TypeError('Invalid login snapshot');
  if (!text(value.loginId)) throw new TypeError('Missing loginId in login snapshot');
  const loginId = value.loginId.trim();
  if (expected.loginId !== undefined && loginId !== expected.loginId) {
    throw new TypeError('Login snapshot loginId mismatch');
  }
  if (typeof value.state !== 'string' || !LOGIN_STATES.has(value.state)) {
    throw new TypeError('Invalid state in login snapshot');
  }
  if (typeof value.harness !== 'string' || !LOGIN_HARNESSES.has(value.harness)) {
    throw new TypeError('Invalid harness in login snapshot');
  }
  if (expected.harness !== undefined && value.harness !== expected.harness) {
    throw new TypeError('Login snapshot harness mismatch');
  }
  if (typeof value.mode !== 'string' || !LOGIN_MODES.has(value.mode)) {
    throw new TypeError('Invalid mode in login snapshot');
  }
  if (!text(value.accountId)) throw new TypeError('Missing accountId in login snapshot');
  const accountId = value.accountId.trim();
  if (expected.accountId !== undefined && accountId !== expected.accountId) {
    throw new TypeError('Login snapshot accountId mismatch');
  }
  if (!text(value.expiresAt)) throw new TypeError('Missing expiresAt in login snapshot');

  const out: {
    loginId: string;
    state: AccountLoginState;
    harness: AccountLoginHarness;
    mode: AccountLoginMode;
    accountId: string;
    expiresAt: string;
    accountLabel?: string | null;
    expectedHandle?: string | null;
    account?: AccountRecord | null;
    url?: string | null;
    userCode?: string | null;
    argv?: readonly string[] | null;
    commandDisplay?: string | null;
    error?: string | null;
  } = {
    loginId,
    state: value.state as AccountLoginState,
    harness: value.harness as AccountLoginHarness,
    mode: value.mode as AccountLoginMode,
    accountId,
    expiresAt: value.expiresAt.trim(),
  };

  if (value.accountLabel !== undefined) out.accountLabel = nullableText(value.accountLabel);
  if (value.expectedHandle !== undefined) out.expectedHandle = nullableText(value.expectedHandle);
  if (value.account !== undefined) {
    out.account = value.account === null ? null : decodeAccountRow(value.account, accountId);
  }
  if (value.url !== undefined) out.url = decodeLoginUrl(value.url);
  if (value.userCode !== undefined) out.userCode = nullableText(value.userCode);
  if (value.argv !== undefined) {
    if (value.argv === null) {
      out.argv = null;
    } else if (Array.isArray(value.argv) && value.argv.every(item => typeof item === 'string')) {
      out.argv = Object.freeze([...value.argv]);
    } else {
      throw new TypeError('Invalid argv in login snapshot');
    }
  }
  if (value.commandDisplay !== undefined) out.commandDisplay = nullableText(value.commandDisplay);
  if (value.error !== undefined) out.error = nullableText(value.error);
  return Object.freeze(out);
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

export interface AccountRemovalPlan extends Readonly<Data> {
  readonly removable: boolean;
  readonly revision: string;
  readonly agents: readonly Readonly<Data>[];
}

export interface AccountLoginHarnessEntry extends Readonly<Data> {
  readonly harness: AccountLoginHarness;
}

export interface AccountPermitScope {
  readonly capabilities: readonly string[];
  lookup(kind: string, id: string): Data | undefined;
}

function decodeRemovalPlan(value: unknown): AccountRemovalPlan {
  if (
    !record(value) ||
    typeof value.removable !== 'boolean' ||
    !text(value.revision) ||
    !Array.isArray(value.agents) ||
    !value.agents.every(record)
  ) {
    throw new TypeError('Invalid accounts.removal payload');
  }
  return Object.freeze({
    ...value,
    removable: value.removable,
    revision: value.revision.trim(),
    agents: Object.freeze(value.agents.map(entry => Object.freeze({ ...entry }))),
  });
}

function decodeLoginHarnessesList(value: unknown): readonly AccountLoginHarnessEntry[] {
  if (!record(value) || !Array.isArray(value.harnesses)) {
    throw new TypeError('Invalid accounts.login.harnesses payload');
  }
  return Object.freeze(
    value.harnesses.map(item => {
      if (!record(item) || !text(item.harness)) {
        throw new TypeError('Invalid login harness entry');
      }
      const canonical = canonicalLoginHarness(item.harness);
      if (!canonical) {
        throw new TypeError('Unsupported login harness');
      }
      return Object.freeze({ ...item, harness: canonical });
    }),
  );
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

  static decodeList(value: unknown): AccountListResult {
    return decodeAccountList(value);
  }

  static decodeGet(value: unknown, expectedId: string): AccountRecord {
    return decodeWrappedAccount(value, expectedId);
  }

  static decodeRemoval(value: unknown): AccountRemovalPlan {
    return decodeRemovalPlan(value);
  }

  static decodeLoginHarnesses(value: unknown): readonly AccountLoginHarnessEntry[] {
    return decodeLoginHarnessesList(value);
  }

  static decodeLoginSnapshot(
    value: unknown,
    expected?: { loginId?: string; accountId?: string; harness?: AccountLoginHarness },
  ): AccountLoginSnapshot {
    return decodeLoginSnapshot(value, expected);
  }

  static canonicalHarness(raw: string): AccountLoginHarness | null {
    return canonicalLoginHarness(raw);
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

  removalPlan(): Promise<Answer<AccountRemovalPlan>> {
    return this.call(Account.removalMethod, { id: this.id }, decodeRemovalPlan, { query: true });
  }

  static loginHarnesses(binding: ObjectBinding): Promise<Answer<readonly AccountLoginHarnessEntry[]>> {
    return new Account(binding, { id: binding.daemonBootId }).call(
      Account.loginHarnessesMethod,
      {},
      decodeLoginHarnessesList,
      { query: true },
    );
  }

  static loginStatus(binding: ObjectBinding, loginId: string): Promise<Answer<AccountLoginSnapshot>> {
    if (!text(loginId)) throw new TypeError('Missing login id');
    const cleanLoginId = loginId.trim();
    return new Account(binding, { id: binding.daemonBootId }).call(
      Account.loginStatusMethod,
      { loginId: cleanLoginId },
      value => decodeLoginSnapshot(value, { loginId: cleanLoginId }),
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
  ): Promise<Answer<AccountLoginSnapshot>> {
    const expectedHarness = canonicalLoginHarness(input.harness);
    const params: Record<string, unknown> = { harness: input.harness };
    if (input.label !== undefined) params.label = input.label;
    if (input.accountId !== undefined) params.accountId = input.accountId;
    if (input.proxyUrl !== undefined) params.proxyUrl = input.proxyUrl;
    if (input.preferDeviceCode === true) params.preferDeviceCode = true;
    const expectedAccountId = input.accountId !== undefined ? input.accountId.trim() : undefined;
    return new Account(binding, { id: binding.daemonBootId }).call(
      Account.loginStartMethod,
      params,
      value =>
        decodeLoginSnapshot(value, {
          ...(expectedHarness ? { harness: expectedHarness } : {}),
          ...(expectedAccountId ? { accountId: expectedAccountId } : {}),
        }),
      { callId },
    );
  }

  static cancelLogin(
    binding: ObjectBinding,
    loginId: string,
    callId?: string,
  ): Promise<Answer<AccountLoginSnapshot>> {
    if (!text(loginId)) throw new TypeError('Missing login id');
    const cleanLoginId = loginId.trim();
    return new Account(binding, { id: binding.daemonBootId }).call(
      Account.loginCancelMethod,
      { loginId: cleanLoginId },
      value => decodeLoginSnapshot(value, { loginId: cleanLoginId }),
      { callId },
    );
  }
}

function hasOnlyKeys(obj: Data, allowed: readonly string[]): boolean {
  const allowedSet = new Set(allowed);
  return Object.keys(obj).every(k => allowedSet.has(k));
}

export function permitsAccount(call: unknown, scope?: AccountPermitScope): boolean {
  if (!exact(call, 'mode', 'method', 'params') || call.mode !== 'query') return false;
  if (call.method === Account.listMethod || call.method === Account.loginHarnessesMethod) {
    return exact(call.params);
  }
  if (call.method === Account.getMethod || call.method === Account.removalMethod) {
    return exact(call.params, 'id') && text(call.params.id);
  }
  if (call.method === Account.loginStatusMethod) {
    if (!exact(call.params, 'loginId') || !text(call.params.loginId) || call.params.loginId !== call.params.loginId.trim() || !scope) return false;
    return scope.lookup('AccountLogin', call.params.loginId)?.loginId === call.params.loginId;
  }
  if (call.method === Account.proxyGetMethod) {
    return exact(call.params, 'agentId') && text(call.params.agentId);
  }
  if (
    call.method !== 'live.command' ||
    !exact(call.params, 'callId', 'method', 'params') ||
    !text(call.params.callId) ||
    !scope
  ) {
    return false;
  }
  const innerMethod = call.params.method;
  const p = call.params.params;
  if (!record(p)) return false;

  if (innerMethod === Account.renameMethod) {
    if (!exact(p, 'id', 'label') || !text(p.id) || p.id !== p.id.trim() || !text(p.label)) return false;
    return scope.lookup('Account', p.id)?.id === p.id;
  }
  if (
    innerMethod === Account.pauseMethod ||
    innerMethod === Account.resumeMethod ||
    innerMethod === Account.refreshUsageMethod
  ) {
    if (!exact(p, 'id') || !text(p.id) || p.id !== p.id.trim()) return false;
    return scope.lookup('Account', p.id)?.id === p.id;
  }
  if (innerMethod === Account.removeMethod) {
    if (
      !exact(p, 'id', 'revision') ||
      !text(p.id) ||
      p.id !== p.id.trim() ||
      !text(p.revision) ||
      p.revision !== p.revision.trim()
    ) {
      return false;
    }
    const account = scope.lookup('Account', p.id);
    const removal = scope.lookup('AccountRemoval', p.id);
    return account?.id === p.id && removal?.id === p.id && removal.revision === p.revision;
  }
  if (innerMethod === Account.proxySetMethod) {
    if (
      !exact(p, 'id', 'proxyUrl') ||
      !text(p.id) ||
      p.id !== p.id.trim() ||
      !(p.proxyUrl === null || text(p.proxyUrl))
    ) {
      return false;
    }
    return scope.lookup('Account', p.id)?.id === p.id;
  }
  if (innerMethod === Account.attachMethod) {
    if (
      !hasOnlyKeys(p, ['agentId', 'accountId', 'own', 'harness', 'replace']) ||
      !text(p.agentId) ||
      p.agentId !== p.agentId.trim()
    ) {
      return false;
    }
    if (p.own === true) {
      if (p.accountId !== undefined || p.replace !== undefined || (p.harness !== undefined && !text(p.harness))) {
        return false;
      }
      return scope.lookup('Agent', p.agentId)?.agentId === p.agentId;
    }
    if (
      p.own !== undefined ||
      p.harness !== undefined ||
      !text(p.accountId) ||
      p.accountId !== p.accountId.trim() ||
      (p.replace !== undefined && typeof p.replace !== 'boolean')
    ) {
      return false;
    }
    const agent = scope.lookup('Agent', p.agentId);
    const account = scope.lookup('Account', p.accountId);
    return agent?.agentId === p.agentId && account?.id === p.accountId;
  }
  if (innerMethod === Account.detachMethod) {
    if (!exact(p, 'agentId', 'harness') || !text(p.agentId) || p.agentId !== p.agentId.trim() || !text(p.harness)) return false;
    return scope.lookup('Agent', p.agentId)?.agentId === p.agentId;
  }
  if (innerMethod === Account.loginStartMethod) {
    if (!hasOnlyKeys(p, ['harness', 'label', 'accountId', 'proxyUrl', 'preferDeviceCode']) || !text(p.harness)) {
      return false;
    }
    if (
      (p.label !== undefined && !text(p.label)) ||
      (p.accountId !== undefined && (!text(p.accountId) || p.accountId !== p.accountId.trim())) ||
      (p.proxyUrl !== undefined && p.proxyUrl !== null && !text(p.proxyUrl)) ||
      (p.preferDeviceCode !== undefined && typeof p.preferDeviceCode !== 'boolean')
    ) {
      return false;
    }
    const canonical = canonicalLoginHarness(p.harness);
    if (!canonical) return false;
    const offered = scope.lookup('LoginHarness', canonical);
    if (offered?.harness !== canonical) return false;
    if (p.accountId !== undefined) {
      return scope.lookup('Account', p.accountId)?.id === p.accountId;
    }
    return true;
  }
  if (innerMethod === Account.loginCancelMethod) {
    if (!exact(p, 'loginId') || !text(p.loginId) || p.loginId !== p.loginId.trim()) return false;
    return scope.lookup('AccountLogin', p.loginId)?.loginId === p.loginId;
  }
  return false;
}
