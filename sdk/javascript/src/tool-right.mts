import { NexusObject, type Answer, type ObjectBinding } from '../src/object.mjs';

type Data = Record<string, unknown>;
const record = (v: unknown): v is Data => !!v && typeof v === 'object' && !Array.isArray(v);
const exact = (v: unknown, ...keys: string[]): v is Data =>
  record(v) && Object.keys(v).length === keys.length && keys.every(k => Object.hasOwn(v, k));
const text = (v: unknown): v is string => typeof v === 'string' && !!v.trim() && v.length <= 1024;
const nonNegInt = (v: unknown): v is number =>
  typeof v === 'number' && Number.isInteger(v) && v >= 0 && Number.isSafeInteger(v);
const safeInt = (v: unknown): v is number =>
  typeof v === 'number' && Number.isInteger(v) && Number.isSafeInteger(v);
const nullableText = (v: unknown): string | null => {
  if (v === null || v === undefined) return null;
  if (typeof v !== 'string') throw new TypeError('Expected string or null');
  const trimmed = v.trim();
  return trimmed ? trimmed : null;
};
const stringArray = (v: unknown, label: string): readonly string[] => {
  if (v === undefined) return Object.freeze([]);
  if (!Array.isArray(v) || !v.every(item => typeof item === 'string')) {
    throw new TypeError(`Invalid ${label}`);
  }
  return Object.freeze([...v]);
};

const MAX_AUDIT_LIMIT = 200;
const EFFECTS = new Set<ToolRightEffect>(['allow', 'deny']);

export type ToolRightEffect = 'allow' | 'deny';

export interface ToolRightEntry {
  readonly agentId: string;
  readonly agentName: string | null;
  readonly target: string;
  readonly effect: ToolRightEffect;
  readonly originScope: string | null;
  readonly updatedAt: number;
  readonly updatedBy: string;
  readonly note: string | null;
}

export interface ToolRightListResult {
  readonly revision: number;
  readonly defaultPolicy: string;
  readonly migrationVersion: number;
  readonly enforceDenyAll: boolean;
  readonly enforceDenyAllProviders: readonly string[];
  readonly updatedAt: number | null;
  readonly grants: readonly ToolRightEntry[];
}

export interface ToolRightEffectiveTool {
  readonly toolId: string;
  readonly wireName: string;
  readonly allowed: boolean;
  readonly effect: ToolRightEffect;
  readonly reason: string;
  readonly matchedTarget: string | null;
  readonly isOverride: boolean;
  readonly wouldDeny: boolean;
  readonly globalEnabled: boolean;
  readonly blockedBy: string | null;
  readonly canGrantForAgent: boolean;
}

export interface ToolRightEffectiveProvider {
  readonly providerId: string;
  readonly displayName: string;
  readonly online: boolean;
  readonly allowed: boolean;
  readonly effect: ToolRightEffect;
  readonly reason: string;
  readonly matchedTarget: string | null;
  readonly isOverride: boolean;
  readonly wouldDeny: boolean;
  readonly globalEnabled: boolean;
  readonly blockedBy: string | null;
  readonly canGrantForAgent: boolean;
  readonly source: string | null;
  readonly pluginId: string | null;
  readonly pluginDisplayName: string | null;
  readonly tools: readonly ToolRightEffectiveTool[];
}

export interface ToolRightEffectiveResult {
  readonly revision: number;
  readonly agentId: string;
  readonly agentName: string | null;
  readonly origin: string;
  readonly defaultPolicy: string;
  readonly migrationVersion: number;
  readonly enforceDenyAll: boolean;
  readonly enforceDenyAllProviders: readonly string[];
  readonly overrides: readonly ToolRightEntry[];
  readonly providers: readonly ToolRightEffectiveProvider[];
}

export interface ToolRightAuditEntry {
  readonly revision: number;
  readonly at: number;
  readonly actor: string;
  readonly op: string;
  readonly agentId: string;
  readonly agentName: string | null;
  readonly target: string | null;
  readonly effect: ToolRightEffect | null;
  readonly removedCount: number | null;
  readonly note: string | null;
}

export interface ToolRightAuditResult {
  readonly revision: number;
  readonly entries: readonly ToolRightAuditEntry[];
}

export interface ToolRightGlobalTool {
  readonly toolId: string;
  readonly wireName: string;
  readonly enabled: boolean;
}

export interface ToolRightGlobalProvider {
  readonly providerId: string;
  readonly displayName: string;
  readonly online: boolean;
  readonly enabled: boolean;
  readonly source: string | null;
  readonly pluginId: string | null;
  readonly pluginDisplayName: string | null;
  readonly tools: readonly ToolRightGlobalTool[];
}

export interface ToolRightGlobalResult {
  readonly revision: number;
  readonly defaultPolicy: string;
  readonly migrationVersion: number;
  readonly enforceDenyAll: boolean;
  readonly disabledProviders: readonly string[];
  readonly disabledTools: readonly string[];
  readonly providers: readonly ToolRightGlobalProvider[];
}

export interface ToolRightMutationResult {
  readonly revision: number;
  readonly entry: ToolRightEntry;
  readonly changed: boolean;
}

export interface ToolRightResetResult {
  readonly revision: number;
  readonly agentId: string;
  readonly agentName: string | null;
  readonly removedCount: number;
}

export interface ToolRightSetGlobalResult {
  readonly revision: number;
  readonly target: string;
  readonly enabled: boolean;
  readonly changed: boolean;
  readonly notifiedSessions: number;
}

export interface ToolRightPermitScope {
  readonly capabilities: readonly string[];
  lookup(kind: string, id: string): Data | undefined;
}

function isValidProviderFilter(value: unknown): value is string {
  return text(value) && !value.includes('/') && !value.includes('*') && !value.includes('__');
}

function isValidTargetSegment(value: string): boolean {
  return (
    value.length > 0 &&
    value.length <= 256 &&
    !/[\x00-\x1f\x7f\s]/.test(value) &&
    !value.includes('*') &&
    !value.includes('/') &&
    !value.includes('__')
  );
}

/** Parse and canonicalize `*`, `<provider>`, `<provider>/<tool>`, or `<provider>__<tool>`
 * matching Nexus `GrantTarget::parse`. */
export function canonicalToolRightTarget(raw: string): string {
  if (!text(raw)) throw new TypeError('Missing tool right target');
  const trimmed = raw.trim();
  if (trimmed === '*') return '*';
  if (trimmed.includes('/')) {
    const parts = trimmed.split('/');
    if (parts.length !== 2 || !isValidTargetSegment(parts[0]) || !isValidTargetSegment(parts[1])) {
      throw new TypeError(`Invalid tool right target '${trimmed}'`);
    }
    return `${parts[0]}/${parts[1]}`;
  }
  if (trimmed.includes('__')) {
    const parts = trimmed.split('__');
    if (parts.length !== 2 || !isValidTargetSegment(parts[0]) || !isValidTargetSegment(parts[1])) {
      throw new TypeError(`Invalid tool right target '${trimmed}'`);
    }
    return `${parts[0]}/${parts[1]}`;
  }
  if (!isValidTargetSegment(trimmed)) {
    throw new TypeError(`Invalid tool right target '${trimmed}'`);
  }
  return trimmed;
}

function tryCanonicalToolRightTarget(value: unknown): string | null {
  if (!text(value)) return null;
  try {
    return canonicalToolRightTarget(value);
  } catch {
    return null;
  }
}

function decodeEffect(value: unknown): ToolRightEffect {
  if (typeof value !== 'string' || !EFFECTS.has(value as ToolRightEffect)) {
    throw new TypeError('Invalid tool right effect');
  }
  return value as ToolRightEffect;
}

function decodeEntry(value: unknown, expectedAgentId?: string): ToolRightEntry {
  if (
    !record(value) ||
    !text(value.agentId) ||
    !text(value.target) ||
    !safeInt(value.updatedAt) ||
    !text(value.updatedBy)
  ) {
    throw new TypeError('Invalid tool right entry');
  }
  const agentId = value.agentId.trim();
  if (expectedAgentId !== undefined && agentId !== expectedAgentId) {
    throw new TypeError('Tool right entry agentId mismatch');
  }
  return Object.freeze({
    agentId,
    agentName: nullableText(value.agentName),
    target: value.target.trim(),
    effect: decodeEffect(value.effect),
    originScope: nullableText(value.originScope),
    updatedAt: value.updatedAt,
    updatedBy: value.updatedBy.trim(),
    note: nullableText(value.note),
  });
}

function decodeEffectiveTool(value: unknown): ToolRightEffectiveTool {
  if (
    !record(value) ||
    !text(value.toolId) ||
    !text(value.wireName) ||
    typeof value.allowed !== 'boolean' ||
    !text(value.reason) ||
    typeof value.isOverride !== 'boolean'
  ) {
    throw new TypeError('Invalid effective tool entry');
  }
  if (value.wouldDeny !== undefined && typeof value.wouldDeny !== 'boolean') {
    throw new TypeError('Invalid wouldDeny in effective tool');
  }
  if (value.globalEnabled !== undefined && typeof value.globalEnabled !== 'boolean') {
    throw new TypeError('Invalid globalEnabled in effective tool');
  }
  if (value.canGrantForAgent !== undefined && typeof value.canGrantForAgent !== 'boolean') {
    throw new TypeError('Invalid canGrantForAgent in effective tool');
  }
  return Object.freeze({
    toolId: value.toolId.trim(),
    wireName: value.wireName.trim(),
    allowed: value.allowed,
    effect: decodeEffect(value.effect),
    reason: value.reason.trim(),
    matchedTarget: nullableText(value.matchedTarget),
    isOverride: value.isOverride,
    wouldDeny: value.wouldDeny === true,
    globalEnabled: value.globalEnabled !== false,
    blockedBy: nullableText(value.blockedBy),
    canGrantForAgent: value.canGrantForAgent !== false,
  });
}

function decodeEffectiveProvider(value: unknown): ToolRightEffectiveProvider {
  if (
    !record(value) ||
    !text(value.providerId) ||
    !text(value.displayName) ||
    typeof value.online !== 'boolean' ||
    typeof value.allowed !== 'boolean' ||
    !text(value.reason) ||
    typeof value.isOverride !== 'boolean' ||
    !Array.isArray(value.tools)
  ) {
    throw new TypeError('Invalid effective provider entry');
  }
  if (value.wouldDeny !== undefined && typeof value.wouldDeny !== 'boolean') {
    throw new TypeError('Invalid wouldDeny in effective provider');
  }
  if (value.globalEnabled !== undefined && typeof value.globalEnabled !== 'boolean') {
    throw new TypeError('Invalid globalEnabled in effective provider');
  }
  if (value.canGrantForAgent !== undefined && typeof value.canGrantForAgent !== 'boolean') {
    throw new TypeError('Invalid canGrantForAgent in effective provider');
  }
  return Object.freeze({
    providerId: value.providerId.trim(),
    displayName: value.displayName.trim(),
    online: value.online,
    allowed: value.allowed,
    effect: decodeEffect(value.effect),
    reason: value.reason.trim(),
    matchedTarget: nullableText(value.matchedTarget),
    isOverride: value.isOverride,
    wouldDeny: value.wouldDeny === true,
    globalEnabled: value.globalEnabled !== false,
    blockedBy: nullableText(value.blockedBy),
    canGrantForAgent: value.canGrantForAgent !== false,
    source: nullableText(value.source),
    pluginId: nullableText(value.pluginId),
    pluginDisplayName: nullableText(value.pluginDisplayName),
    tools: Object.freeze(value.tools.map(decodeEffectiveTool)),
  });
}

function decodeGlobalTool(value: unknown): ToolRightGlobalTool {
  if (
    !record(value) ||
    !text(value.toolId) ||
    !text(value.wireName) ||
    typeof value.enabled !== 'boolean'
  ) {
    throw new TypeError('Invalid global tool entry');
  }
  return Object.freeze({
    toolId: value.toolId.trim(),
    wireName: value.wireName.trim(),
    enabled: value.enabled,
  });
}

function decodeGlobalProvider(value: unknown): ToolRightGlobalProvider {
  if (
    !record(value) ||
    !text(value.providerId) ||
    !text(value.displayName) ||
    typeof value.online !== 'boolean' ||
    typeof value.enabled !== 'boolean' ||
    !Array.isArray(value.tools)
  ) {
    throw new TypeError('Invalid global provider entry');
  }
  return Object.freeze({
    providerId: value.providerId.trim(),
    displayName: value.displayName.trim(),
    online: value.online,
    enabled: value.enabled,
    source: nullableText(value.source),
    pluginId: nullableText(value.pluginId),
    pluginDisplayName: nullableText(value.pluginDisplayName),
    tools: Object.freeze(value.tools.map(decodeGlobalTool)),
  });
}

function decodeAuditEntry(value: unknown): ToolRightAuditEntry {
  if (
    !record(value) ||
    !nonNegInt(value.revision) ||
    !safeInt(value.at) ||
    !text(value.actor) ||
    !text(value.op) ||
    !text(value.agentId)
  ) {
    throw new TypeError('Invalid tool right audit entry');
  }
  let effect: ToolRightEffect | null = null;
  if (value.effect !== undefined && value.effect !== null) {
    effect = decodeEffect(value.effect);
  }
  let removedCount: number | null = null;
  if (value.removedCount !== undefined && value.removedCount !== null) {
    if (!nonNegInt(value.removedCount)) throw new TypeError('Invalid removedCount in audit entry');
    removedCount = value.removedCount;
  }
  return Object.freeze({
    revision: value.revision,
    at: value.at,
    actor: value.actor.trim(),
    op: value.op.trim(),
    agentId: value.agentId.trim(),
    agentName: nullableText(value.agentName),
    target: nullableText(value.target),
    effect,
    removedCount,
    note: nullableText(value.note),
  });
}

function assertOptionalRevision(value: unknown): number | undefined {
  if (value === undefined) return undefined;
  if (!nonNegInt(value)) throw new TypeError('expectedRevision must be a non-negative integer');
  return value;
}

function assertOptionalNote(value: unknown): string | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== 'string') throw new TypeError('note must be a string');
  const trimmed = value.trim();
  if (!trimmed) return undefined;
  if (trimmed.length > 1024) throw new TypeError('note exceeds maximum length');
  return trimmed;
}

export class ToolRight extends NexusObject {
  static readonly listMethod = 'mcp_hub.list';
  static readonly effectiveMethod = 'mcp_hub.effective';
  static readonly auditMethod = 'mcp_hub.audit';
  static readonly globalMethod = 'mcp_hub.global';

  static readonly grantMethod = 'mcp_hub.grant';
  static readonly revokeMethod = 'mcp_hub.revoke';
  static readonly resetMethod = 'mcp_hub.reset';
  static readonly setGlobalMethod = 'mcp_hub.set_global';

  constructor(binding: ObjectBinding, snapshot: { agentId: string }) {
    if (!text(snapshot.agentId)) throw new TypeError('Missing agentId for ToolRight');
    super(binding, snapshot.agentId.trim());
    Object.freeze(this);
  }

  static decodeList(value: unknown): ToolRightListResult {
    if (
      !record(value) ||
      !nonNegInt(value.revision) ||
      !text(value.defaultPolicy) ||
      !Array.isArray(value.grants)
    ) {
      throw new TypeError('Invalid mcp_hub.list payload');
    }
    const migrationVersion =
      value.migrationVersion === undefined ? 0 : value.migrationVersion;
    if (!nonNegInt(migrationVersion)) throw new TypeError('Invalid migrationVersion');
    if (value.enforceDenyAll !== undefined && typeof value.enforceDenyAll !== 'boolean') {
      throw new TypeError('Invalid enforceDenyAll');
    }
    let updatedAt: number | null = null;
    if (value.updatedAt !== undefined && value.updatedAt !== null) {
      if (!safeInt(value.updatedAt)) throw new TypeError('Invalid updatedAt');
      updatedAt = value.updatedAt;
    }
    return Object.freeze({
      revision: value.revision,
      defaultPolicy: value.defaultPolicy.trim(),
      migrationVersion,
      enforceDenyAll: value.enforceDenyAll === true,
      enforceDenyAllProviders: stringArray(
        value.enforceDenyAllProviders,
        'enforceDenyAllProviders',
      ),
      updatedAt,
      grants: Object.freeze(value.grants.map(entry => decodeEntry(entry))),
    });
  }

  static decodeEffective(value: unknown, expectedAgentId?: string): ToolRightEffectiveResult {
    if (
      !record(value) ||
      !nonNegInt(value.revision) ||
      !text(value.agentId) ||
      !text(value.origin) ||
      !text(value.defaultPolicy) ||
      !Array.isArray(value.overrides) ||
      !Array.isArray(value.providers)
    ) {
      throw new TypeError('Invalid mcp_hub.effective payload');
    }
    const agentId = value.agentId.trim();
    if (expectedAgentId !== undefined && agentId !== expectedAgentId) {
      throw new TypeError('ToolRight effective agentId mismatch');
    }
    const migrationVersion =
      value.migrationVersion === undefined ? 0 : value.migrationVersion;
    if (!nonNegInt(migrationVersion)) throw new TypeError('Invalid migrationVersion');
    if (value.enforceDenyAll !== undefined && typeof value.enforceDenyAll !== 'boolean') {
      throw new TypeError('Invalid enforceDenyAll');
    }
    return Object.freeze({
      revision: value.revision,
      agentId,
      agentName: nullableText(value.agentName),
      origin: value.origin.trim(),
      defaultPolicy: value.defaultPolicy.trim(),
      migrationVersion,
      enforceDenyAll: value.enforceDenyAll === true,
      enforceDenyAllProviders: stringArray(
        value.enforceDenyAllProviders,
        'enforceDenyAllProviders',
      ),
      overrides: Object.freeze(value.overrides.map(entry => decodeEntry(entry, agentId))),
      providers: Object.freeze(value.providers.map(decodeEffectiveProvider)),
    });
  }

  static decodeAudit(value: unknown): ToolRightAuditResult {
    if (!record(value) || !nonNegInt(value.revision) || !Array.isArray(value.entries)) {
      throw new TypeError('Invalid mcp_hub.audit payload');
    }
    return Object.freeze({
      revision: value.revision,
      entries: Object.freeze(value.entries.map(decodeAuditEntry)),
    });
  }

  static decodeGlobal(value: unknown): ToolRightGlobalResult {
    if (
      !record(value) ||
      !nonNegInt(value.revision) ||
      !text(value.defaultPolicy) ||
      !Array.isArray(value.providers)
    ) {
      throw new TypeError('Invalid mcp_hub.global payload');
    }
    const migrationVersion =
      value.migrationVersion === undefined ? 0 : value.migrationVersion;
    if (!nonNegInt(migrationVersion)) throw new TypeError('Invalid migrationVersion');
    if (value.enforceDenyAll !== undefined && typeof value.enforceDenyAll !== 'boolean') {
      throw new TypeError('Invalid enforceDenyAll');
    }
    return Object.freeze({
      revision: value.revision,
      defaultPolicy: value.defaultPolicy.trim(),
      migrationVersion,
      enforceDenyAll: value.enforceDenyAll === true,
      disabledProviders: stringArray(value.disabledProviders, 'disabledProviders'),
      disabledTools: stringArray(value.disabledTools, 'disabledTools'),
      providers: Object.freeze(value.providers.map(decodeGlobalProvider)),
    });
  }

  /** Extract every canonical global toggle target (`<provider>` and `<provider>/<tool>`)
   * from a validated `mcp_hub.global` snapshot for host-side row binding. */
  static globalTargets(snapshot: ToolRightGlobalResult): readonly string[] {
    const targets: string[] = [];
    for (const provider of snapshot.providers) {
      targets.push(provider.providerId);
      for (const tool of provider.tools) {
        targets.push(`${provider.providerId}/${tool.toolId}`);
      }
    }
    return Object.freeze(targets);
  }

  static list(
    binding: ObjectBinding,
    filter?: { agent?: string; provider?: string },
  ): Promise<Answer<ToolRightListResult>> {
    const params: Record<string, unknown> = {};
    if (filter?.agent !== undefined) {
      if (!text(filter.agent)) throw new TypeError('Invalid agent filter');
      params.agent = filter.agent.trim();
    }
    if (filter?.provider !== undefined) {
      if (!isValidProviderFilter(filter.provider)) {
        throw new TypeError('Invalid provider filter');
      }
      params.provider = filter.provider.trim();
    }
    return new ToolRight(binding, { agentId: binding.daemonBootId }).call(
      ToolRight.listMethod,
      params,
      ToolRight.decodeList,
      { query: true },
    );
  }

  effective(): Promise<Answer<ToolRightEffectiveResult>> {
    return this.call(
      ToolRight.effectiveMethod,
      { agent: this.id },
      value => ToolRight.decodeEffective(value, this.id),
      { query: true },
    );
  }

  static effective(binding: ObjectBinding, agentId: string): Promise<Answer<ToolRightEffectiveResult>> {
    return new ToolRight(binding, { agentId }).effective();
  }

  static audit(
    binding: ObjectBinding,
    options?: { limit?: number },
  ): Promise<Answer<ToolRightAuditResult>> {
    const params: Record<string, unknown> = {};
    if (options?.limit !== undefined) {
      if (!nonNegInt(options.limit) || options.limit < 1 || options.limit > MAX_AUDIT_LIMIT) {
        throw new TypeError(`limit must be an integer between 1 and ${MAX_AUDIT_LIMIT}`);
      }
      params.limit = options.limit;
    }
    return new ToolRight(binding, { agentId: binding.daemonBootId }).call(
      ToolRight.auditMethod,
      params,
      ToolRight.decodeAudit,
      { query: true },
    );
  }

  static global(binding: ObjectBinding): Promise<Answer<ToolRightGlobalResult>> {
    return new ToolRight(binding, { agentId: binding.daemonBootId }).call(
      ToolRight.globalMethod,
      {},
      ToolRight.decodeGlobal,
      { query: true },
    );
  }

  private mutateGrant(
    method: typeof ToolRight.grantMethod | typeof ToolRight.revokeMethod,
    expectedEffect: ToolRightEffect,
    target: string,
    options?: { note?: string; expectedRevision?: number; callId?: string },
  ): Promise<Answer<ToolRightMutationResult>> {
    const expectedTarget = canonicalToolRightTarget(target);
    const params: Record<string, unknown> = { agent: this.id, target: target.trim() };
    const note = assertOptionalNote(options?.note);
    if (note !== undefined) params.note = note;
    const rev = assertOptionalRevision(options?.expectedRevision);
    if (rev !== undefined) params.expectedRevision = rev;
    return this.call(
      method,
      params,
      value => {
        if (
          !record(value) ||
          !nonNegInt(value.revision) ||
          typeof value.changed !== 'boolean'
        ) {
          throw new TypeError(`Invalid ${method} payload`);
        }
        const entry = decodeEntry(value.entry, this.id);
        if (entry.effect !== expectedEffect) {
          throw new TypeError(`Unexpected effect in ${method} reply`);
        }
        if (entry.target !== expectedTarget) {
          throw new TypeError(`Target mismatch in ${method} reply`);
        }
        return Object.freeze({
          revision: value.revision,
          entry,
          changed: value.changed,
        });
      },
      { command: true, callId: options?.callId },
    );
  }

  grant(
    target: string,
    options?: { note?: string; expectedRevision?: number; callId?: string },
  ): Promise<Answer<ToolRightMutationResult>> {
    return this.mutateGrant(ToolRight.grantMethod, 'allow', target, options);
  }

  revoke(
    target: string,
    options?: { note?: string; expectedRevision?: number; callId?: string },
  ): Promise<Answer<ToolRightMutationResult>> {
    return this.mutateGrant(ToolRight.revokeMethod, 'deny', target, options);
  }

  reset(
    options?: { target?: string; expectedRevision?: number; callId?: string },
  ): Promise<Answer<ToolRightResetResult>> {
    const params: Record<string, unknown> = { agent: this.id };
    if (options?.target !== undefined) {
      canonicalToolRightTarget(options.target);
      params.target = options.target.trim();
    }
    const rev = assertOptionalRevision(options?.expectedRevision);
    if (rev !== undefined) params.expectedRevision = rev;
    return this.call(
      ToolRight.resetMethod,
      params,
      value => {
        if (
          !record(value) ||
          !nonNegInt(value.revision) ||
          !text(value.agentId) ||
          value.agentId.trim() !== this.id ||
          !nonNegInt(value.removedCount)
        ) {
          throw new TypeError('Invalid mcp_hub.reset payload');
        }
        return Object.freeze({
          revision: value.revision,
          agentId: this.id,
          agentName: nullableText(value.agentName),
          removedCount: value.removedCount,
        });
      },
      { command: true, callId: options?.callId },
    );
  }

  static setGlobal(
    binding: ObjectBinding,
    target: string,
    enabled: boolean,
    options?: { note?: string; expectedRevision?: number; callId?: string },
  ): Promise<Answer<ToolRightSetGlobalResult>> {
    const expectedTarget = canonicalToolRightTarget(target);
    if (expectedTarget === '*') {
      throw new TypeError('Global tool right target must be a provider or provider/tool');
    }
    if (typeof enabled !== 'boolean') {
      throw new TypeError('enabled must be a boolean');
    }
    const cleanTarget = target.trim();
    const params: Record<string, unknown> = { target: cleanTarget, enabled };
    const note = assertOptionalNote(options?.note);
    if (note !== undefined) params.note = note;
    const rev = assertOptionalRevision(options?.expectedRevision);
    if (rev !== undefined) params.expectedRevision = rev;
    return new ToolRight(binding, { agentId: binding.daemonBootId }).call(
      ToolRight.setGlobalMethod,
      params,
      value => {
        if (
          !record(value) ||
          !nonNegInt(value.revision) ||
          !text(value.target) ||
          value.target.trim() !== expectedTarget ||
          typeof value.enabled !== 'boolean' ||
          value.enabled !== enabled ||
          typeof value.changed !== 'boolean' ||
          !nonNegInt(value.notifiedSessions)
        ) {
          throw new TypeError('Invalid mcp_hub.set_global payload');
        }
        return Object.freeze({
          revision: value.revision,
          target: expectedTarget,
          enabled: value.enabled,
          changed: value.changed,
          notifiedSessions: value.notifiedSessions,
        });
      },
      { command: true, callId: options?.callId },
    );
  }
}

function hasOnlyKeys(obj: Data, allowed: readonly string[]): boolean {
  const allowedSet = new Set(allowed);
  return Object.keys(obj).every(k => allowedSet.has(k));
}

export function permitsToolRight(call: unknown, scope?: ToolRightPermitScope): boolean {
  if (!record(call)) return false;

  if (call.mode === 'query') {
    if (!exact(call, 'mode', 'method', 'params') || !record(call.params)) return false;
    const params = call.params;
    if (call.method === ToolRight.globalMethod) {
      return exact(params);
    }
    if (call.method === ToolRight.listMethod) {
      if (!hasOnlyKeys(params, ['agent', 'provider'])) return false;
      return (
        (params.agent === undefined || text(params.agent)) &&
        (params.provider === undefined || isValidProviderFilter(params.provider))
      );
    }
    if (call.method === ToolRight.effectiveMethod) {
      return exact(params, 'agent') && text(params.agent);
    }
    if (call.method === ToolRight.auditMethod) {
      if (Object.keys(params).length === 0) return true;
      return (
        exact(params, 'limit') &&
        nonNegInt(params.limit) &&
        params.limit >= 1 &&
        params.limit <= MAX_AUDIT_LIMIT
      );
    }
    return false;
  }

  if (
    call.mode !== 'command' ||
    !exact(call, 'mode', 'kind', 'commandId', 'idempotencyKey', 'params') ||
    !text(call.commandId) ||
    call.idempotencyKey !== call.commandId ||
    !record(call.params) ||
    !scope
  ) {
    return false;
  }
  const kind = call.kind;
  const p = call.params;

  if (kind === ToolRight.grantMethod || kind === ToolRight.revokeMethod) {
    if (!hasOnlyKeys(p, ['agent', 'target', 'note', 'expectedRevision'])) return false;
    if (!text(p.agent) || tryCanonicalToolRightTarget(p.target) === null) return false;
    if (p.note !== undefined && !text(p.note)) return false;
    if (p.expectedRevision !== undefined && !nonNegInt(p.expectedRevision)) return false;
    const agentId = p.agent.trim();
    if (agentId !== p.agent) return false;
    const agent = scope.lookup('Agent', agentId);
    return agent?.agentId === agentId;
  }

  if (kind === ToolRight.resetMethod) {
    if (!hasOnlyKeys(p, ['agent', 'target', 'expectedRevision'])) return false;
    if (!text(p.agent)) return false;
    if (p.target !== undefined && tryCanonicalToolRightTarget(p.target) === null) return false;
    if (p.expectedRevision !== undefined && !nonNegInt(p.expectedRevision)) return false;
    const agentId = p.agent.trim();
    if (agentId !== p.agent) return false;
    const agent = scope.lookup('Agent', agentId);
    return agent?.agentId === agentId;
  }

  if (kind === ToolRight.setGlobalMethod) {
    if (!hasOnlyKeys(p, ['target', 'enabled', 'note', 'expectedRevision'])) return false;
    const canonical = tryCanonicalToolRightTarget(p.target);
    if (canonical === null || canonical === '*' || typeof p.enabled !== 'boolean') return false;
    if (p.note !== undefined && !text(p.note)) return false;
    if (p.expectedRevision !== undefined && !nonNegInt(p.expectedRevision)) return false;
    const targetRow = scope.lookup('ToolRightGlobal', canonical);
    return targetRow?.target === canonical;
  }

  return false;
}
