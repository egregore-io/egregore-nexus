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

export type ProgramSignedInState = 'signed_in' | 'signed_out' | 'unknown';

export interface ProgramLaunchability {
  readonly headed: boolean;
  readonly headless: boolean;
}

export interface ProgramAvailabilityEntry {
  readonly kind: string;
  readonly installed: boolean;
  readonly version: string | null;
  readonly launchable: ProgramLaunchability;
  readonly signedInState: ProgramSignedInState;
}

export interface ProgramAvailabilityResult {
  readonly checkedAtMs: number;
  readonly harnesses: readonly ProgramAvailabilityEntry[];
}

export interface ProgramModelOption {
  readonly id: string;
  readonly name: string;
  readonly provider?: string;
  readonly extra: Readonly<Data>;
}

export interface ProgramModelsResult {
  readonly kind: string;
  readonly status: string;
  readonly models: readonly ProgramModelOption[];
  readonly raw: Readonly<Data>;
}

const SIGNED_IN_STATES = new Set<ProgramSignedInState>(['signed_in', 'signed_out', 'unknown']);

function decodeAvailabilityEntry(value: unknown): ProgramAvailabilityEntry {
  if (
    !record(value) ||
    !text(value.kind) ||
    typeof value.installed !== 'boolean' ||
    !record(value.launchable) ||
    typeof value.launchable.headed !== 'boolean' ||
    typeof value.launchable.headless !== 'boolean' ||
    typeof value.signedInState !== 'string' ||
    !SIGNED_IN_STATES.has(value.signedInState as ProgramSignedInState)
  ) {
    throw new TypeError('Invalid harness availability entry');
  }
  const signedInState: ProgramSignedInState = value.signedInState as ProgramSignedInState;
  return Object.freeze({
    kind: value.kind.trim(),
    installed: value.installed,
    version: nullableText(value.version),
    launchable: Object.freeze({
      headed: value.launchable.headed,
      headless: value.launchable.headless,
    }),
    signedInState,
  });
}

function decodeAvailability(value: unknown): ProgramAvailabilityResult {
  if (
    !record(value) ||
    typeof value.checkedAtMs !== 'number' ||
    !Number.isFinite(value.checkedAtMs) ||
    !Array.isArray(value.harnesses)
  ) {
    throw new TypeError('Invalid harness.availability payload');
  }
  return Object.freeze({
    checkedAtMs: value.checkedAtMs,
    harnesses: Object.freeze(value.harnesses.map(decodeAvailabilityEntry)),
  });
}

function decodeModelOption(value: unknown): ProgramModelOption {
  if (!record(value) || !text(value.id) || !text(value.name)) {
    throw new TypeError('Invalid harness model entry');
  }
  const provider = nullableText(value.provider);
  return Object.freeze(
    provider
      ? { id: value.id.trim(), name: value.name.trim(), provider, extra: Object.freeze({ ...value }) }
      : { id: value.id.trim(), name: value.name.trim(), extra: Object.freeze({ ...value }) },
  );
}

function decodeModels(expectedKind: string, value: unknown): ProgramModelsResult {
  if (!record(value) || !text(value.kind) || !text(value.status) || !Array.isArray(value.models)) {
    throw new TypeError('Invalid harness.models payload');
  }
  const kind = value.kind.trim();
  if (kind.toLowerCase() !== expectedKind.toLowerCase()) {
    throw new TypeError('Harness models kind mismatch');
  }
  return Object.freeze({
    kind,
    status: value.status.trim(),
    models: Object.freeze(value.models.map(decodeModelOption)),
    raw: Object.freeze({ ...value }),
  });
}

export class Program extends NexusObject {
  static readonly availabilityMethod = 'harness.availability';
  static readonly modelsMethod = 'harness.models';

  constructor(binding: ObjectBinding, snapshot: { kind: string }) {
    if (!text(snapshot.kind)) throw new TypeError('Missing program kind');
    super(binding, snapshot.kind.trim());
    Object.freeze(this);
  }

  static list(binding: ObjectBinding): Promise<Answer<ProgramAvailabilityResult>> {
    return new Program(binding, { kind: binding.daemonBootId }).call(
      Program.availabilityMethod,
      {},
      decodeAvailability,
      { query: true },
    );
  }

  models(options?: { refresh?: boolean }): Promise<Answer<ProgramModelsResult>> {
    const params: Record<string, unknown> =
      options?.refresh === true ? { kind: this.id, refresh: true } : { kind: this.id };
    return this.call(Program.modelsMethod, params, value => decodeModels(this.id, value), { query: true });
  }
}

export function permitsProgram(call: unknown): boolean {
  if (!exact(call, 'mode', 'method', 'params') || call.mode !== 'query') return false;
  if (call.method === Program.availabilityMethod) return exact(call.params);
  if (call.method === Program.modelsMethod) {
    if (exact(call.params, 'kind')) return text(call.params.kind);
    if (exact(call.params, 'kind', 'refresh')) {
      return text(call.params.kind) && typeof call.params.refresh === 'boolean';
    }
  }
  return false;
}
