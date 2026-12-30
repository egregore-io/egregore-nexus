import { NexusObject, type Answer, type ObjectBinding } from '../src/object.mjs';

type Data = Record<string, unknown>;
const record = (v: unknown): v is Data => !!v && typeof v === 'object' && !Array.isArray(v);
const exact = (v: unknown, ...keys: string[]): v is Data =>
  record(v) && Object.keys(v).length === keys.length && keys.every(k => Object.hasOwn(v, k));
const utf8ByteLength = (v: string): number => new TextEncoder().encode(v).length;
const text = (v: unknown): v is string => typeof v === 'string' && !!v.trim() && v.length <= 1024;
const pathText = (v: unknown): v is string =>
  typeof v === 'string' && !!v.trim() && utf8ByteLength(v) <= 4096;
const nullableText = (v: unknown): string | null => {
  if (v === null || v === undefined) return null;
  if (typeof v !== 'string') throw new TypeError('Expected string or null');
  const trimmed = v.trim();
  return trimmed ? trimmed : null;
};
const nullableFinite = (v: unknown): number | null => {
  if (v === null || v === undefined) return null;
  if (typeof v !== 'number' || !Number.isFinite(v)) throw new TypeError('Expected finite number or null');
  return v;
};

export interface ScriptFingerprint {
  readonly path: string;
  readonly sha256: string;
}

export interface ScriptIdentityActivity {
  readonly event: string;
  readonly at: number;
  readonly from?: ScriptFingerprint | string;
}

export interface ScriptIdentitySnapshot {
  readonly agentId: string | null;
  readonly name: string;
  readonly owner: string | null;
  readonly state: 'active' | 'revoked';
  readonly fingerprint: ScriptFingerprint | null;
  readonly lastSeenAt: number | null;
  readonly createdAt: number | null;
  readonly activity?: readonly ScriptIdentityActivity[];
}

function decodeFingerprint(value: unknown): ScriptFingerprint | null {
  if (value === null || value === undefined) return null;
  if (!record(value) || !pathText(value.path) || !text(value.sha256)) {
    throw new TypeError('Invalid script fingerprint');
  }
  return Object.freeze({ path: value.path.trim(), sha256: value.sha256.trim() });
}

function decodeActivity(value: unknown): readonly ScriptIdentityActivity[] {
  if (!Array.isArray(value)) throw new TypeError('Invalid script identity activity list');
  return Object.freeze(
    value.map(entry => {
      if (!record(entry) || !text(entry.event) || typeof entry.at !== 'number' || !Number.isFinite(entry.at)) {
        throw new TypeError('Invalid script identity activity entry');
      }
      const eventName = entry.event.trim();
      let from: ScriptFingerprint | string | null = null;
      if (entry.from !== undefined && entry.from !== null) {
        if (eventName === 'fingerprint_changed') {
          from = decodeFingerprint(entry.from);
        } else if (typeof entry.from === 'string') {
          const trimmed = entry.from.trim();
          if (!trimmed || trimmed.length > 1024) {
            throw new TypeError('Invalid script identity activity origin');
          }
          from = trimmed;
        } else if (record(entry.from)) {
          from = decodeFingerprint(entry.from);
        } else {
          throw new TypeError('Invalid script identity activity origin');
        }
      }
      return Object.freeze(
        from !== null
          ? { event: eventName, at: entry.at, from }
          : { event: eventName, at: entry.at },
      );
    }),
  );
}

function decodeScriptIdentity(value: unknown, requireActivity: boolean): ScriptIdentitySnapshot {
  if (!record(value) || !pathText(value.name)) {
    throw new TypeError('Invalid script identity row');
  }
  if (value.state !== 'active' && value.state !== 'revoked') {
    throw new TypeError('Invalid script identity state');
  }
  const state: 'active' | 'revoked' = value.state;
  const base: ScriptIdentitySnapshot = {
    agentId: nullableText(value.agentId),
    name: value.name.trim(),
    owner: nullableText(value.owner),
    state,
    fingerprint: decodeFingerprint(value.fingerprint),
    lastSeenAt: nullableFinite(value.lastSeenAt),
    createdAt: nullableFinite(value.createdAt),
  };
  if (requireActivity || value.activity !== undefined) {
    return Object.freeze({ ...base, activity: decodeActivity(value.activity) });
  }
  return Object.freeze(base);
}

export class ScriptIdentity extends NexusObject {
  static readonly listMethod = 'local.system.list';
  static readonly showMethod = 'local.system.show';
  readonly name: string;
  readonly agentId: string | null;

  constructor(binding: ObjectBinding, snapshot: Pick<ScriptIdentitySnapshot, 'name' | 'agentId'>) {
    if (!pathText(snapshot.name)) {
      throw new TypeError('Missing script identity name');
    }
    const cleanName = snapshot.name.trim();
    const pinnedAgentId =
      snapshot.agentId && snapshot.agentId.trim() ? snapshot.agentId.trim() : null;
    super(binding, pinnedAgentId ?? cleanName);
    this.name = cleanName;
    this.agentId = pinnedAgentId;
    Object.freeze(this);
  }

  static list(binding: ObjectBinding): Promise<Answer<readonly ScriptIdentitySnapshot[]>> {
    const queryRoot = new ScriptIdentity(binding, { name: binding.daemonBootId, agentId: binding.daemonBootId });
    return queryRoot.call(
      ScriptIdentity.listMethod,
      {},
      value => {
        if (!Array.isArray(value)) throw new TypeError('Invalid script identity list');
        return Object.freeze(value.map(row => decodeScriptIdentity(row, false)));
      },
      { query: true },
    );
  }

  show(): Promise<Answer<ScriptIdentitySnapshot>> {
    return this.call(
      ScriptIdentity.showMethod,
      { name: this.name },
      value => {
        const decoded = decodeScriptIdentity(value, true);
        if (decoded.name !== this.name) {
          throw new TypeError('Script identity name mismatch');
        }
        if (this.agentId !== null && decoded.agentId !== this.agentId) {
          throw new TypeError('Script identity agentId mismatch');
        }
        return decoded;
      },
      { query: true },
    );
  }

  static async listDetailed(binding: ObjectBinding): Promise<Answer<readonly ScriptIdentitySnapshot[]>> {
    const listAnswer = await ScriptIdentity.list(binding);
    if (
      listAnswer.state === 'not_reached' ||
      listAnswer.state === 'refused' ||
      listAnswer.state === 'unknown'
    ) {
      return listAnswer;
    }
    if (listAnswer.state !== 'done') {
      return { state: 'unknown', callId: listAnswer.callId };
    }
    const detailed = await Promise.all(
      listAnswer.value.map(async summary => {
        if (binding.signal.aborted || !binding.current()) return summary;
        const shown = await new ScriptIdentity(binding, summary).show();
        return shown.state === 'done' ? shown.value : summary;
      }),
    );
    if (binding.signal.aborted || !binding.current()) {
      return { state: 'unknown', callId: listAnswer.callId };
    }
    return {
      state: 'done',
      callId: listAnswer.callId,
      value: Object.freeze(detailed),
    };
  }
}

export function permitsScriptIdentity(call: unknown): boolean {
  if (!exact(call, 'mode', 'method', 'params') || call.mode !== 'query') return false;
  if (call.method === ScriptIdentity.listMethod) return exact(call.params);
  if (call.method === ScriptIdentity.showMethod) {
    return exact(call.params, 'name') && pathText(call.params.name);
  }
  return false;
}
