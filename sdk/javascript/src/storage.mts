import { NexusObject, type Answer, type ObjectBinding } from '../src/object.mjs';

export interface StorageEntry {
  readonly key: string;
  readonly kind: string;
  readonly label: string;
  readonly owner: string | null;
  readonly bytes: number | null;
  readonly files: number | null;
  readonly modifiedAt: number | null;
  readonly inUse: boolean | null;
  readonly former: boolean;
}
export interface StorageSnapshot {
  readonly measuredAt: number;
  readonly incomplete: boolean;
  readonly entries: readonly StorageEntry[];
}

const count = (v: unknown) => typeof v === 'number' && Number.isSafeInteger(v) && v >= 0;
function decode(value: unknown): StorageSnapshot {
  const data = value as StorageSnapshot;
  if (!count(data?.measuredAt) || typeof data.incomplete !== 'boolean' || !Array.isArray(data.entries)) {
    throw new TypeError('Invalid storage snapshot');
  }
  const keys = new Set<string>();
  const entries = data.entries.map((item: StorageEntry) => {
    const { key, kind, label, owner, bytes, files, modifiedAt, inUse, former } = item;
    if (!key || typeof key !== 'string' || keys.has(key) || typeof kind !== 'string' ||
        typeof label !== 'string' || !(owner === null || typeof owner === 'string') ||
        ![bytes, files, modifiedAt].every(v => v === null || count(v)) ||
        !(inUse === null || typeof inUse === 'boolean') || typeof former !== 'boolean') {
      throw new TypeError('Invalid storage entry');
    }
    keys.add(key);
    return Object.freeze({ key, kind, label, owner, bytes, files, modifiedAt, inUse, former });
  });
  return Object.freeze({
    measuredAt: data.measuredAt,
    incomplete: data.incomplete,
    entries: Object.freeze(entries),
  });
}

/** Local operator inventory. No caller-supplied filesystem paths. */
export class Storage extends NexusObject {
  static list(binding: ObjectBinding): Promise<Answer<StorageSnapshot>> {
    return new Storage(binding, binding.daemonBootId).call('storage.list', {}, decode, { query: true });
  }
}
