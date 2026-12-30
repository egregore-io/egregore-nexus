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
const nullableFinite = (v: unknown): number | null => {
  if (v === null || v === undefined) return null;
  if (typeof v !== 'number' || !Number.isFinite(v)) throw new TypeError('Expected finite number or null');
  return v;
};

export interface OwnerProfileSummary {
  readonly ownerId: string;
  readonly name: string;
  readonly email: string | null;
  readonly shareEmailWithPeers: boolean;
  readonly updatedAtMs: number | null;
}

export interface OwnerMetadata {
  readonly ownerId: string;
  readonly metadata: Readonly<Record<string, unknown>>;
  readonly revision: number;
  readonly etag: string | null;
}

export interface OwnerProfileSnapshot {
  readonly ownerId: string;
  readonly name: string;
  readonly displayName: string | null;
  readonly avatar: Readonly<Record<string, unknown>> | null;
  readonly email: string | null;
  readonly shareEmailWithPeers: boolean;
  readonly emailSupported: true;
  readonly updatedAtMs: number | null;
  readonly revision: number;
}

function decodeOwnerProfileSummary(value: unknown): OwnerProfileSummary {
  if (!record(value) || !text(value.ownerId) || !value.ownerId.startsWith('h_') || !text(value.name)) {
    throw new TypeError('Invalid owner profile payload');
  }
  if (typeof value.shareEmailWithPeers !== 'boolean') {
    throw new TypeError('Invalid owner profile email sharing flag');
  }
  return Object.freeze({
    ownerId: value.ownerId.trim(),
    name: value.name.trim(),
    email: nullableText(value.email),
    shareEmailWithPeers: value.shareEmailWithPeers,
    updatedAtMs: nullableFinite(value.updatedAtMs),
  });
}

function decodeOwnerMetadata(expectedOwnerId: string, value: unknown): OwnerMetadata {
  if (!record(value) || value.entity !== 'agent' || !record(value.metadata)) {
    throw new TypeError('Invalid owner metadata payload');
  }
  const hasAgentId = value.agentId !== undefined && value.agentId !== null;
  const hasId = value.id !== undefined && value.id !== null;
  if (!hasAgentId && !hasId) {
    throw new TypeError('Missing owner metadata identity');
  }
  if (hasAgentId && (!text(value.agentId) || value.agentId.trim() !== expectedOwnerId)) {
    throw new TypeError('Owner metadata identity mismatch');
  }
  if (hasId && (!text(value.id) || value.id.trim() !== expectedOwnerId)) {
    throw new TypeError('Owner metadata identity mismatch');
  }
  const revision = value.revision;
  if (typeof revision !== 'number' || !Number.isFinite(revision) || revision < 0) {
    throw new TypeError('Invalid owner metadata revision');
  }
  return Object.freeze({
    ownerId: expectedOwnerId,
    metadata: Object.freeze({ ...value.metadata }),
    revision,
    etag: nullableText(value.etag),
  });
}

export class Me extends NexusObject {
  static readonly profileMethod = 'owner.profile.get';
  static readonly metadataMethod = 'metadata.get';
  readonly name: string;

  constructor(binding: ObjectBinding, snapshot: { ownerId: string; name: string }) {
    if (!text(snapshot.ownerId) || !snapshot.ownerId.startsWith('h_')) {
      throw new TypeError('Invalid owner identity');
    }
    super(binding, snapshot.ownerId.trim());
    this.name = snapshot.name.trim();
    Object.freeze(this);
  }

  static profile(binding: ObjectBinding): Promise<Answer<OwnerProfileSummary>> {
    const queryRoot = new Me(binding, { ownerId: `h_${binding.daemonBootId}`, name: '' });
    return queryRoot.call(Me.profileMethod, {}, decodeOwnerProfileSummary, { query: true });
  }

  metadata(): Promise<Answer<OwnerMetadata>> {
    return this.call(
      Me.metadataMethod,
      { entity: 'agent', id: this.id },
      value => decodeOwnerMetadata(this.id, value),
      { query: true },
    );
  }

  static async read(binding: ObjectBinding): Promise<Answer<OwnerProfileSnapshot>> {
    const profileAnswer = await Me.profile(binding);
    if (
      profileAnswer.state === 'not_reached' ||
      profileAnswer.state === 'refused' ||
      profileAnswer.state === 'unknown'
    ) {
      return profileAnswer;
    }
    if (profileAnswer.state !== 'done') {
      return { state: 'unknown', callId: profileAnswer.callId };
    }
    const summary = profileAnswer.value;
    const me = new Me(binding, summary);
    const metaAnswer = await me.metadata();
    if (
      metaAnswer.state === 'not_reached' ||
      metaAnswer.state === 'refused' ||
      metaAnswer.state === 'unknown'
    ) {
      return metaAnswer;
    }
    if (metaAnswer.state !== 'done') {
      return { state: 'unknown', callId: metaAnswer.callId };
    }
    const meta = metaAnswer.value.metadata;
    const rawDisplay = typeof meta.displayName === 'string' ? meta.displayName.trim() : '';
    const avatar = record(meta.avatar) ? Object.freeze({ ...meta.avatar }) : null;
    // Private email always comes strictly from owner.profile.get, never agent-readable metadata.
    return {
      state: 'done',
      callId: metaAnswer.callId,
      value: Object.freeze({
        ownerId: summary.ownerId,
        name: summary.name,
        displayName: rawDisplay || null,
        avatar,
        email: summary.email,
        shareEmailWithPeers: summary.shareEmailWithPeers,
        emailSupported: true as const,
        updatedAtMs: summary.updatedAtMs,
        revision: metaAnswer.value.revision,
      }),
    };
  }
}

export function permitsMe(call: unknown): boolean {
  if (!exact(call, 'mode', 'method', 'params') || call.mode !== 'query') return false;
  if (call.method === Me.profileMethod) return exact(call.params);
  if (call.method === Me.metadataMethod) {
    return (
      exact(call.params, 'entity', 'id') &&
      call.params.entity === 'agent' &&
      text(call.params.id) &&
      call.params.id.startsWith('h_')
    );
  }
  return false;
}
