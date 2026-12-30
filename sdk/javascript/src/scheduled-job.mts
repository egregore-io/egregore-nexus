import { NexusObject, type Answer, type ObjectBinding } from '../src/object.mjs';

type Data = Record<string, unknown>;
const record = (v: unknown): v is Data => !!v && typeof v === 'object' && !Array.isArray(v);
const exact = (v: unknown, ...keys: string[]): v is Data =>
  record(v) && Object.keys(v).length === keys.length && keys.every(k => Object.hasOwn(v, k));
const hasOnlyKeys = (obj: Data, allowed: readonly string[]): boolean => {
  const allowedSet = new Set(allowed);
  return Object.keys(obj).every(k => allowedSet.has(k));
};
const text = (v: unknown, max = 1024): v is string =>
  typeof v === 'string' && !!v.trim() && v.length <= max;
const boundedString = (v: unknown, max: number): v is string =>
  typeof v === 'string' && v.length <= max;
const nullableText = (v: unknown, max = 8192): string | null => {
  if (v === null || v === undefined) return null;
  if (typeof v !== 'string' || v.length > max) throw new TypeError('Expected string or null');
  const trimmed = v.trim();
  return trimmed ? trimmed : null;
};
const optionalText = (v: unknown, max = 8192): string | undefined => {
  if (v === undefined || v === null) return undefined;
  if (typeof v !== 'string' || v.length > max) throw new TypeError('Expected string');
  return v;
};
const finite = (v: unknown): number => {
  if (typeof v !== 'number' || !Number.isFinite(v)) throw new TypeError('Expected finite number');
  return v;
};
const nullableFinite = (v: unknown): number | null => {
  if (v === null || v === undefined) return null;
  if (typeof v !== 'number' || !Number.isFinite(v)) throw new TypeError('Expected finite number or null');
  return v;
};
const optionalFinite = (v: unknown): number | undefined => {
  if (v === undefined || v === null) return undefined;
  if (typeof v !== 'number' || !Number.isFinite(v)) throw new TypeError('Expected finite number');
  return v;
};
const stringArray = (v: unknown, maxItem = 4096): readonly string[] => {
  if (!Array.isArray(v) || !v.every(item => typeof item === 'string' && item.length <= maxItem)) {
    throw new TypeError('Expected string array');
  }
  return Object.freeze([...v]);
};

export type JobKind = 'reminder' | 'script' | 'watcher' | 'subscribed';
export type JobDelivery = 'wake' | 'quiet';
export type JobMisfirePolicy = 'skip' | 'run_once';
export type JobNotifyWhen = 'always' | 'on_error' | 'on_output' | 'on_change' | 'never';

const JOB_KINDS = new Set<JobKind>(['reminder', 'script', 'watcher', 'subscribed']);
const JOB_DELIVERIES = new Set<JobDelivery>(['wake', 'quiet']);
const JOB_MISFIRE_POLICIES = new Set<JobMisfirePolicy>(['skip', 'run_once']);
const JOB_NOTIFY_WHEN = new Set<JobNotifyWhen>(['always', 'on_error', 'on_output', 'on_change', 'never']);

export interface ScheduledJobSnapshot {
  readonly id: string;
  readonly name: string;
  readonly kind: JobKind;
  readonly target: string;
  readonly delivery: JobDelivery;
  readonly message: string;
  readonly scheduleKind: string;
  readonly intervalSecs: number | null;
  readonly clockHour: number | null;
  readonly clockMinute: number | null;
  readonly weekdays: readonly string[];
  readonly runAtMs: number | null;
  readonly timeZone: string;
  readonly misfirePolicy: JobMisfirePolicy;
  readonly ownerActorId: string;
  readonly allowedActors: readonly string[];
  readonly enabled: boolean;
  readonly nextRunAtMs: number | null;
  readonly lastRunAtMs: number | null;
  readonly lastStatus: string | null;
  readonly lastError: string | null;
  readonly createdAtMs: number;
  readonly updatedAtMs: number;
  readonly program?: string;
  readonly args?: readonly string[];
  readonly cwd?: string;
  readonly timeoutSecs?: number;
  readonly notifyWhen?: JobNotifyWhen;
  readonly maxEventsPerMinute?: number;
  readonly restartInitialBackoffMs?: number;
  readonly eventFilter?: unknown;
  readonly proposedByActorId?: string;
  readonly approvalState?: string;
  readonly lastOutputHash?: string;
  readonly runningSinceMs?: number;
  readonly lastLineSeenAtMs?: number;
  readonly lastLineExcerpt?: string;
  readonly restartCount?: number;
}

export interface ScheduledJobRun {
  readonly id: string;
  readonly jobId: string;
  readonly scheduledForMs: number;
  readonly startedAtMs: number;
  readonly finishedAtMs: number;
  readonly status: string;
  readonly messageId: string | null;
  readonly error: string | null;
  readonly exitCode?: number;
  readonly timedOut?: boolean;
  readonly durationMs?: number;
  readonly outputExcerpt?: string;
}

export interface AgentJobSource {
  readonly source: string;
  readonly kind: string;
  readonly fromOutside: boolean;
  readonly title: string;
  readonly summary: string;
  readonly schedule: Readonly<Data> | null;
  readonly nextRunAt: number | null;
  readonly paused: boolean;
  readonly provenSender: boolean;
  readonly enabled: boolean;
  readonly mutedBy: string | null;
  readonly mutedAt: number | null;
  readonly lastDeliveredAt: number | null;
  readonly deliveredToday: number;
  readonly failure: Readonly<Data> | null;
  readonly otherReceivers: readonly Readonly<Data>[];
  readonly lastSeenAt: number | null;
}

export interface AgentJobsResult {
  readonly agentId: string;
  readonly items: readonly AgentJobSource[];
}

export interface JobRecentMessage {
  readonly id: string;
  readonly at: number;
  readonly text: string;
  readonly status: string;
  readonly reason?: string;
}

export interface JobRecentMessagesResult {
  readonly source: string;
  readonly agentId: string;
  readonly messages: readonly JobRecentMessage[];
}

export interface JobNotificationEntry {
  readonly id: string;
  readonly kind: 'notification';
  readonly source: string | null;
  readonly summary: string | null;
  readonly body: string;
  readonly when: number;
  readonly deliveryState: string;
  readonly messageId: string | null;
  readonly agentId: string | null;
  readonly agentName: string | null;
  readonly threadId: string | null;
  readonly seen: boolean;
}

export interface JobNotificationPage {
  readonly items: readonly JobNotificationEntry[];
  readonly nextBefore: number | null;
  readonly nextBeforeId: string | null;
  readonly hasMore: boolean;
  readonly incomplete: boolean;
}

export interface JobNotificationFeedOptions {
  readonly limit?: number;
  readonly before?: number;
  readonly beforeId?: string;
  readonly source?: string;
}

export interface JobRecentNotificationsOptions {
  readonly sinceMs?: number;
  readonly nowMs?: number;
  readonly maxPages?: number;
  readonly pageSize?: number;
  readonly source?: string;
}

export interface JobMuteResult {
  readonly source: string;
  readonly agentId: string;
  readonly enabled: boolean;
  readonly mutedBy: string | null;
  readonly mutedAt: number | null;
}

export interface JobDeleteResult {
  readonly deleted: boolean;
  readonly id: string;
}

export interface JobRunNowResult {
  readonly id: string;
  readonly status: string;
}

export interface ScheduledJobCreateInput {
  readonly name: string;
  readonly kind?: JobKind;
  readonly target?: string;
  readonly delivery?: JobDelivery;
  readonly message?: string;
  readonly scheduleKind?: string;
  readonly intervalSecs?: number;
  readonly clockHour?: number;
  readonly clockMinute?: number;
  readonly weekdays?: readonly string[];
  readonly runAtMs?: number;
  readonly timeZone?: string;
  readonly misfirePolicy?: JobMisfirePolicy;
  readonly allowedActors?: readonly string[];
  readonly enabled?: boolean;
  readonly program?: string;
  readonly args?: readonly string[];
  readonly cwd?: string;
  readonly timeoutSecs?: number;
  readonly notifyWhen?: JobNotifyWhen;
  readonly maxEventsPerMinute?: number;
  readonly restartInitialBackoffMs?: number;
  readonly eventFilter?: unknown;
}

export interface ScheduledJobUpdateInput {
  readonly name?: string;
  readonly target?: string;
  readonly delivery?: JobDelivery;
  readonly message?: string;
  readonly scheduleKind?: string;
  readonly intervalSecs?: number | null;
  readonly clockHour?: number | null;
  readonly clockMinute?: number | null;
  readonly weekdays?: readonly string[];
  readonly runAtMs?: number | null;
  readonly timeZone?: string;
  readonly misfirePolicy?: JobMisfirePolicy;
  readonly enabled?: boolean;
  readonly program?: string;
  readonly args?: readonly string[];
  readonly cwd?: string | null;
  readonly timeoutSecs?: number;
  readonly notifyWhen?: JobNotifyWhen;
  readonly maxEventsPerMinute?: number;
  readonly restartInitialBackoffMs?: number;
  readonly eventFilter?: unknown;
}

function decodeJobRow(value: unknown, expectedId?: string): ScheduledJobSnapshot {
  if (!record(value) || !text(value.id, 256) || !text(value.name, 256)) {
    throw new TypeError('Invalid scheduled job payload');
  }
  const id = value.id.trim();
  if (expectedId !== undefined && id !== expectedId) {
    throw new TypeError('Scheduled job id mismatch');
  }
  if (typeof value.kind !== 'string' || !JOB_KINDS.has(value.kind as JobKind)) {
    throw new TypeError('Invalid scheduled job kind');
  }
  if (!boundedString(value.target, 256)) {
    throw new TypeError('Invalid scheduled job target');
  }
  if (typeof value.delivery !== 'string' || !JOB_DELIVERIES.has(value.delivery as JobDelivery)) {
    throw new TypeError('Invalid scheduled job delivery');
  }
  if (!boundedString(value.message, 8192)) {
    throw new TypeError('Invalid scheduled job message');
  }
  if (!text(value.scheduleKind, 64) || !boundedString(value.timeZone, 128)) {
    throw new TypeError('Invalid scheduled job schedule');
  }
  if (typeof value.misfirePolicy !== 'string' || !JOB_MISFIRE_POLICIES.has(value.misfirePolicy as JobMisfirePolicy)) {
    throw new TypeError('Invalid scheduled job misfirePolicy');
  }
  if (!text(value.ownerActorId, 256) || typeof value.enabled !== 'boolean') {
    throw new TypeError('Invalid scheduled job ownership or state');
  }
  let notifyWhen: JobNotifyWhen | undefined;
  if (value.notifyWhen !== undefined && value.notifyWhen !== null) {
    if (typeof value.notifyWhen !== 'string' || !JOB_NOTIFY_WHEN.has(value.notifyWhen as JobNotifyWhen)) {
      throw new TypeError('Invalid scheduled job notifyWhen');
    }
    notifyWhen = value.notifyWhen as JobNotifyWhen;
  }
  const row: ScheduledJobSnapshot = {
    id,
    name: value.name.trim(),
    kind: value.kind as JobKind,
    target: value.target,
    delivery: value.delivery as JobDelivery,
    message: value.message,
    scheduleKind: value.scheduleKind.trim(),
    intervalSecs: nullableFinite(value.intervalSecs),
    clockHour: nullableFinite(value.clockHour),
    clockMinute: nullableFinite(value.clockMinute),
    weekdays: stringArray(value.weekdays, 32),
    runAtMs: nullableFinite(value.runAtMs),
    timeZone: value.timeZone.trim() || 'UTC',
    misfirePolicy: value.misfirePolicy as JobMisfirePolicy,
    ownerActorId: value.ownerActorId.trim(),
    allowedActors: stringArray(value.allowedActors, 256),
    enabled: value.enabled,
    nextRunAtMs: nullableFinite(value.nextRunAtMs),
    lastRunAtMs: nullableFinite(value.lastRunAtMs),
    lastStatus: nullableText(value.lastStatus, 128),
    lastError: nullableText(value.lastError, 8192),
    createdAtMs: finite(value.createdAtMs),
    updatedAtMs: finite(value.updatedAtMs),
    ...(value.program !== undefined && value.program !== null ? { program: optionalText(value.program, 1024) } : {}),
    ...(value.args !== undefined && value.args !== null ? { args: stringArray(value.args, 4096) } : {}),
    ...(value.cwd !== undefined && value.cwd !== null ? { cwd: optionalText(value.cwd, 4096) } : {}),
    ...(value.timeoutSecs !== undefined && value.timeoutSecs !== null ? { timeoutSecs: optionalFinite(value.timeoutSecs) } : {}),
    ...(notifyWhen !== undefined ? { notifyWhen } : {}),
    ...(value.maxEventsPerMinute !== undefined && value.maxEventsPerMinute !== null
      ? { maxEventsPerMinute: optionalFinite(value.maxEventsPerMinute) }
      : {}),
    ...(value.restartInitialBackoffMs !== undefined && value.restartInitialBackoffMs !== null
      ? { restartInitialBackoffMs: optionalFinite(value.restartInitialBackoffMs) }
      : {}),
    ...(value.eventFilter !== undefined && value.eventFilter !== null ? { eventFilter: value.eventFilter } : {}),
    ...(value.proposedByActorId !== undefined && value.proposedByActorId !== null
      ? { proposedByActorId: optionalText(value.proposedByActorId, 256) }
      : {}),
    ...(value.approvalState !== undefined && value.approvalState !== null
      ? { approvalState: optionalText(value.approvalState, 64) }
      : {}),
    ...(value.lastOutputHash !== undefined && value.lastOutputHash !== null
      ? { lastOutputHash: optionalText(value.lastOutputHash, 256) }
      : {}),
    ...(value.runningSinceMs !== undefined && value.runningSinceMs !== null
      ? { runningSinceMs: optionalFinite(value.runningSinceMs) }
      : {}),
    ...(value.lastLineSeenAtMs !== undefined && value.lastLineSeenAtMs !== null
      ? { lastLineSeenAtMs: optionalFinite(value.lastLineSeenAtMs) }
      : {}),
    ...(value.lastLineExcerpt !== undefined && value.lastLineExcerpt !== null
      ? { lastLineExcerpt: optionalText(value.lastLineExcerpt, 8192) }
      : {}),
    ...(value.restartCount !== undefined && value.restartCount !== null
      ? { restartCount: optionalFinite(value.restartCount) }
      : {}),
  };
  return Object.freeze(row);
}

function decodeWrappedJob(value: unknown, expectedId?: string, expectedEnabled?: boolean): ScheduledJobSnapshot {
  if (!record(value)) throw new TypeError('Invalid wrapped job payload');
  const job = decodeJobRow(value.job, expectedId);
  if (expectedEnabled !== undefined && job.enabled !== expectedEnabled) {
    throw new TypeError('Scheduled job enabled state mismatch');
  }
  return job;
}

function decodeJobRun(value: unknown, expectedJobId: string): ScheduledJobRun {
  if (!record(value) || !text(value.id, 256) || !text(value.jobId, 256) || !text(value.status, 64)) {
    throw new TypeError('Invalid scheduled job run payload');
  }
  const jobId = value.jobId.trim();
  if (jobId !== expectedJobId) {
    throw new TypeError('Scheduled job run jobId mismatch');
  }
  if (value.timedOut !== undefined && value.timedOut !== null && typeof value.timedOut !== 'boolean') {
    throw new TypeError('Invalid scheduled job run timedOut');
  }
  return Object.freeze({
    id: value.id.trim(),
    jobId,
    scheduledForMs: finite(value.scheduledForMs),
    startedAtMs: finite(value.startedAtMs),
    finishedAtMs: finite(value.finishedAtMs),
    status: value.status.trim(),
    messageId: nullableText(value.messageId, 256),
    error: nullableText(value.error, 8192),
    ...(value.exitCode !== undefined && value.exitCode !== null ? { exitCode: optionalFinite(value.exitCode) } : {}),
    ...(typeof value.timedOut === 'boolean' ? { timedOut: value.timedOut } : {}),
    ...(value.durationMs !== undefined && value.durationMs !== null ? { durationMs: optionalFinite(value.durationMs) } : {}),
    ...(value.outputExcerpt !== undefined && value.outputExcerpt !== null
      ? { outputExcerpt: optionalText(value.outputExcerpt, 16384) }
      : {}),
  });
}

function decodeAgentJobSource(value: unknown): AgentJobSource {
  if (
    !record(value) ||
    !text(value.source, 256) ||
    !text(value.kind, 64) ||
    typeof value.fromOutside !== 'boolean' ||
    typeof value.title !== 'string' ||
    typeof value.summary !== 'string' ||
    typeof value.paused !== 'boolean' ||
    typeof value.provenSender !== 'boolean' ||
    typeof value.enabled !== 'boolean' ||
    !Array.isArray(value.otherReceivers)
  ) {
    throw new TypeError('Invalid agent job source row');
  }
  if (value.schedule !== null && value.schedule !== undefined && !record(value.schedule)) {
    throw new TypeError('Invalid agent job source schedule');
  }
  if (value.failure !== null && value.failure !== undefined && !record(value.failure)) {
    throw new TypeError('Invalid agent job source failure');
  }
  const otherReceivers = value.otherReceivers.map(entry => {
    if (!record(entry)) throw new TypeError('Invalid otherReceiver row');
    return Object.freeze({ ...entry });
  });
  return Object.freeze({
    source: value.source.trim(),
    kind: value.kind.trim(),
    fromOutside: value.fromOutside,
    title: value.title,
    summary: value.summary,
    schedule: record(value.schedule) ? Object.freeze({ ...value.schedule }) : null,
    nextRunAt: nullableFinite(value.nextRunAt),
    paused: value.paused,
    provenSender: value.provenSender,
    enabled: value.enabled,
    mutedBy: nullableText(value.mutedBy, 256),
    mutedAt: nullableFinite(value.mutedAt),
    lastDeliveredAt: nullableFinite(value.lastDeliveredAt),
    deliveredToday: finite(value.deliveredToday),
    failure: record(value.failure) ? Object.freeze({ ...value.failure }) : null,
    otherReceivers: Object.freeze(otherReceivers),
    lastSeenAt: nullableFinite(value.lastSeenAt),
  });
}

function decodeRecentMessage(value: unknown): JobRecentMessage {
  if (
    !record(value) ||
    !text(value.id, 256) ||
    typeof value.text !== 'string' ||
    !text(value.status, 64)
  ) {
    throw new TypeError('Invalid job recent message row');
  }
  return Object.freeze({
    id: value.id.trim(),
    at: finite(value.at),
    text: value.text,
    status: value.status.trim(),
    ...(value.reason !== undefined && value.reason !== null ? { reason: optionalText(value.reason, 4096) } : {}),
  });
}

const CREATE_KEYS = [
  'name',
  'kind',
  'target',
  'delivery',
  'message',
  'scheduleKind',
  'intervalSecs',
  'clockHour',
  'clockMinute',
  'weekdays',
  'runAtMs',
  'timeZone',
  'misfirePolicy',
  'allowedActors',
  'enabled',
  'program',
  'args',
  'cwd',
  'timeoutSecs',
  'notifyWhen',
  'maxEventsPerMinute',
  'restartInitialBackoffMs',
  'eventFilter',
] as const;

const UPDATE_PATCH_KEYS = [
  'name',
  'target',
  'delivery',
  'message',
  'scheduleKind',
  'intervalSecs',
  'clockHour',
  'clockMinute',
  'weekdays',
  'runAtMs',
  'timeZone',
  'misfirePolicy',
  'enabled',
  'program',
  'args',
  'cwd',
  'timeoutSecs',
  'notifyWhen',
  'maxEventsPerMinute',
  'restartInitialBackoffMs',
  'eventFilter',
] as const;

const UPDATE_KEYS = ['id', ...UPDATE_PATCH_KEYS] as const;
// Executable fields (program, args, cwd) require explicit one-use main confirmation
// rather than a listed ScheduledJob ID grant alone; exclude them from renderer permits.
const EXECUTABLE_UPDATE_KEYS = new Set<string>(['program', 'args', 'cwd']);
const PERMITTED_UPDATE_KEYS = UPDATE_KEYS.filter(key => !EXECUTABLE_UPDATE_KEYS.has(key));
const CREATE_KEY_SET = new Set<string>(CREATE_KEYS);
const UPDATE_PATCH_KEY_SET = new Set<string>(UPDATE_PATCH_KEYS);
const EXPLICIT_EMPTY_UPDATE_FIELDS = new Set<string>(['message', 'target']);

function buildCreateParams(input: Record<string, unknown>): Record<string, unknown> {
  const params: Record<string, unknown> = {};
  for (const [key, val] of Object.entries(input)) {
    if (val === undefined) continue;
    if (!CREATE_KEY_SET.has(key)) {
      throw new TypeError(`Unsupported scheduled job create field: ${key}`);
    }
    if (typeof val === 'string') {
      const trimmed = val.trim();
      if (!trimmed) continue;
      params[key] = trimmed;
      continue;
    }
    params[key] = val;
  }
  return params;
}

function buildUpdateParams(boundId: string, patch: Record<string, unknown>): Record<string, unknown> {
  if (Object.hasOwn(patch, 'id')) {
    throw new TypeError('Cannot override scheduled job id');
  }
  const params: Record<string, unknown> = {};
  for (const [key, val] of Object.entries(patch)) {
    if (val === undefined) continue;
    if (!UPDATE_PATCH_KEY_SET.has(key)) {
      throw new TypeError(`Unsupported scheduled job update field: ${key}`);
    }
    if (typeof val === 'string') {
      const trimmed = val.trim();
      if (!trimmed) {
        if (EXPLICIT_EMPTY_UPDATE_FIELDS.has(key)) {
          params[key] = '';
        } else if (key === 'cwd') {
          params[key] = null;
        } else {
          throw new TypeError(`Invalid empty value for scheduled job field: ${key}`);
        }
        continue;
      }
      params[key] = trimmed;
      continue;
    }
    params[key] = val;
  }
  if (Object.keys(params).length === 0) {
    throw new TypeError('Scheduled job update requires at least one field');
  }
  params.id = boundId;
  return params;
}

export interface JobPermitScope {
  readonly capabilities: readonly string[];
  lookup(kind: string, id: string): Data | undefined;
}

export class ScheduledJob extends NexusObject {
  static readonly listMethod = 'jobs.list';
  static readonly getMethod = 'jobs.get';
  static readonly runsMethod = 'jobs.runs';
  static readonly forAgentMethod = 'jobs.for_agent';
  static readonly recentMessagesMethod = 'jobs.recent_messages';
  static readonly notificationFeedMethod = 'notification.feed';
  static readonly createMethod = 'jobs.create';
  static readonly updateMethod = 'jobs.update';
  static readonly pauseMethod = 'jobs.pause';
  static readonly resumeMethod = 'jobs.resume';
  static readonly deleteMethod = 'jobs.delete';
  static readonly runNowMethod = 'jobs.runNow';
  static readonly setMutedMethod = 'jobs.set_muted';

  constructor(binding: ObjectBinding, snapshot: Pick<ScheduledJobSnapshot, 'id'>) {
    if (!text(snapshot.id, 256)) {
      throw new TypeError('Missing scheduled job id');
    }
    super(binding, snapshot.id.trim());
    Object.freeze(this);
  }

  static decodeList(value: unknown): readonly ScheduledJobSnapshot[] {
    if (!record(value) || !Array.isArray(value.jobs)) {
      throw new TypeError('Invalid scheduled jobs list');
    }
    return Object.freeze(value.jobs.map(row => decodeJobRow(row)));
  }

  static decodeGet(value: unknown, expectedId: string): ScheduledJobSnapshot {
    return decodeWrappedJob(value, expectedId);
  }

  static decodeForAgent(value: unknown, expectedAgentId: string): AgentJobsResult {
    if (!record(value) || !text(value.agentId, 256) || !Array.isArray(value.items)) {
      throw new TypeError('Invalid jobs.for_agent payload');
    }
    const cleanAgentId = expectedAgentId.trim();
    if (value.agentId.trim() !== cleanAgentId) {
      throw new TypeError('jobs.for_agent agentId mismatch');
    }
    return Object.freeze({
      agentId: cleanAgentId,
      items: Object.freeze(value.items.map(decodeAgentJobSource)),
    });
  }

  static list(binding: ObjectBinding): Promise<Answer<readonly ScheduledJobSnapshot[]>> {
    const root = new ScheduledJob(binding, { id: binding.daemonBootId });
    return root.call(
      ScheduledJob.listMethod,
      {},
      ScheduledJob.decodeList,
      { query: true },
    );
  }

  static get(binding: ObjectBinding, id: string): Promise<Answer<ScheduledJobSnapshot>> {
    return new ScheduledJob(binding, { id }).get();
  }

  get(): Promise<Answer<ScheduledJobSnapshot>> {
    return this.call(
      ScheduledJob.getMethod,
      { id: this.id },
      value => decodeWrappedJob(value, this.id),
      { query: true },
    );
  }

  runs(limit?: number): Promise<Answer<readonly ScheduledJobRun[]>> {
    const params: Record<string, unknown> = { id: this.id };
    if (limit !== undefined) {
      if (!Number.isInteger(limit) || limit < 1 || limit > 500) {
        throw new TypeError('Invalid job runs limit');
      }
      params.limit = limit;
    }
    return this.call(
      ScheduledJob.runsMethod,
      params,
      value => {
        if (!record(value) || !Array.isArray(value.runs)) {
          throw new TypeError('Invalid scheduled job runs payload');
        }
        return Object.freeze(value.runs.map(row => decodeJobRun(row, this.id)));
      },
      { query: true },
    );
  }

  static forAgent(binding: ObjectBinding, agentId: string): Promise<Answer<AgentJobsResult>> {
    if (!text(agentId, 256)) throw new TypeError('Missing agentId');
    const cleanAgentId = agentId.trim();
    const root = new ScheduledJob(binding, { id: binding.daemonBootId });
    return root.call(
      ScheduledJob.forAgentMethod,
      { agentId: cleanAgentId },
      value => {
        if (!record(value) || !text(value.agentId, 256) || !Array.isArray(value.items)) {
          throw new TypeError('Invalid jobs.for_agent payload');
        }
        if (value.agentId.trim() !== cleanAgentId) {
          throw new TypeError('jobs.for_agent agentId mismatch');
        }
        return Object.freeze({
          agentId: cleanAgentId,
          items: Object.freeze(value.items.map(decodeAgentJobSource)),
        });
      },
      { query: true },
    );
  }

  static recentMessages(
    binding: ObjectBinding,
    source: string,
    agentId: string,
    limit?: number,
  ): Promise<Answer<JobRecentMessagesResult>> {
    if (!text(source, 256) || !text(agentId, 256)) {
      throw new TypeError('Missing source or agentId');
    }
    const cleanSource = source.trim();
    const cleanAgentId = agentId.trim();
    const params: Record<string, unknown> = { source: cleanSource, agentId: cleanAgentId };
    if (limit !== undefined) {
      if (!Number.isInteger(limit) || limit < 1 || limit > 20) {
        throw new TypeError('Invalid recent messages limit');
      }
      params.limit = limit;
    }
    const root = new ScheduledJob(binding, { id: binding.daemonBootId });
    return root.call(
      ScheduledJob.recentMessagesMethod,
      params,
      value => {
        if (
          !record(value) ||
          !text(value.source, 256) ||
          !text(value.agentId, 256) ||
          !Array.isArray(value.messages)
        ) {
          throw new TypeError('Invalid jobs.recent_messages payload');
        }
        if (value.source.trim() !== cleanSource || value.agentId.trim() !== cleanAgentId) {
          throw new TypeError('jobs.recent_messages identity mismatch');
        }
        return Object.freeze({
          source: cleanSource,
          agentId: cleanAgentId,
          messages: Object.freeze(value.messages.map(decodeRecentMessage)),
        });
      },
      { query: true },
    );
  }

  static decodeNotificationPage(
    value: unknown,
    expected?: { source?: string; before?: number; beforeId?: string },
  ): JobNotificationPage {
    if (!record(value) || !Array.isArray(value.items) || typeof value.hasMore !== 'boolean') {
      throw new TypeError('Invalid notification.feed payload');
    }
    if (value.incomplete !== undefined && typeof value.incomplete !== 'boolean') {
      throw new TypeError('Invalid incomplete flag in notification.feed payload');
    }
    const incomplete = value.incomplete === true;
    let nextBefore: number | null = null;
    if (value.nextBefore !== undefined && value.nextBefore !== null) {
      if (
        typeof value.nextBefore !== 'number' ||
        !Number.isInteger(value.nextBefore) ||
        !Number.isSafeInteger(value.nextBefore)
      ) {
        throw new TypeError('Invalid nextBefore cursor in notification.feed payload');
      }
      nextBefore = value.nextBefore;
    }
    const nextBeforeId = nullableText(value.nextBeforeId, 512);
    const expectedSource = expected?.source;
    const cursorBefore = expected?.before;
    const cursorBeforeId = expected?.beforeId;
    const items: JobNotificationEntry[] = [];
    for (const raw of value.items) {
      if (
        !record(raw) ||
        !text(raw.id, 512) ||
        raw.kind !== 'notification' ||
        typeof raw.body !== 'string' ||
        typeof raw.when !== 'number' ||
        !Number.isInteger(raw.when) ||
        !Number.isSafeInteger(raw.when) ||
        !text(raw.deliveryState, 64) ||
        typeof raw.seen !== 'boolean'
      ) {
        throw new TypeError('Invalid notification.feed item');
      }
      const entry: JobNotificationEntry = Object.freeze({
        id: raw.id.trim(),
        kind: 'notification' as const,
        source: nullableText(raw.source, 256),
        summary: nullableText(raw.summary, 4096),
        body: raw.body,
        when: raw.when,
        deliveryState: raw.deliveryState.trim(),
        messageId: nullableText(raw.messageId, 512),
        agentId: nullableText(raw.agentId, 256),
        agentName: nullableText(raw.agentName, 256),
        threadId: nullableText(raw.threadId, 256),
        seen: raw.seen,
      });
      if (expectedSource !== undefined && entry.source !== expectedSource) {
        throw new TypeError('notification.feed item source mismatch');
      }
      if (cursorBefore !== undefined) {
        const strictlyBefore =
          cursorBeforeId !== undefined
            ? entry.when < cursorBefore || (entry.when === cursorBefore && entry.id < cursorBeforeId)
            : entry.when < cursorBefore;
        if (!strictlyBefore) {
          throw new TypeError('notification.feed item not strictly before cursor');
        }
      }
      const prev = items[items.length - 1];
      if (prev) {
        const strictlyDescending =
          entry.when < prev.when || (entry.when === prev.when && entry.id < prev.id);
        if (!strictlyDescending) {
          throw new TypeError('notification.feed items not in strict descending order');
        }
      }
      items.push(entry);
    }
    if (!incomplete && value.hasMore) {
      if (items.length === 0) {
        throw new TypeError('Empty nonterminal notification.feed page');
      }
      const last = items[items.length - 1]!;
      if (nextBefore !== last.when || nextBeforeId !== last.id) {
        throw new TypeError('notification.feed cursor does not match last item');
      }
    }
    return Object.freeze({
      items: Object.freeze(items),
      nextBefore,
      nextBeforeId,
      hasMore: value.hasMore,
      incomplete,
    });
  }

  /**
   * Read one page of job notifications from the 0.3.10+ daemon `notification.feed`
   * operation (`kind: "notification"`, tie-safe `(before, beforeId)` paging).
   */
  static notificationFeed(
    binding: ObjectBinding,
    options?: JobNotificationFeedOptions,
  ): Promise<Answer<JobNotificationPage>> {
    const params: Record<string, unknown> = { kind: 'notification' };
    let expectedBefore: number | undefined;
    let expectedBeforeId: string | undefined;
    let expectedSource: string | undefined;
    if (options?.limit !== undefined) {
      if (!Number.isInteger(options.limit) || options.limit < 1 || options.limit > 200) {
        throw new TypeError('Notification feed limit must be an integer between 1 and 200');
      }
      params.limit = options.limit;
    }
    if (options?.before !== undefined) {
      if (
        typeof options.before !== 'number' ||
        !Number.isInteger(options.before) ||
        !Number.isSafeInteger(options.before)
      ) {
        throw new TypeError('Notification feed before cursor must be a safe integer');
      }
      expectedBefore = options.before;
      params.before = options.before;
    }
    if (options?.beforeId !== undefined) {
      if (expectedBefore === undefined) {
        throw new TypeError('Notification feed beforeId requires before');
      }
      if (!text(options.beforeId, 512)) {
        throw new TypeError('Invalid notification feed beforeId');
      }
      expectedBeforeId = options.beforeId.trim();
      params.beforeId = expectedBeforeId;
    }
    if (options?.source !== undefined) {
      if (!text(options.source, 256)) {
        throw new TypeError('Invalid notification feed source filter');
      }
      expectedSource = options.source.trim();
      params.source = expectedSource;
    }
    const root = new ScheduledJob(binding, { id: binding.daemonBootId });
    return root.call(
      ScheduledJob.notificationFeedMethod,
      params,
      value =>
        ScheduledJob.decodeNotificationPage(value, {
          ...(expectedSource !== undefined ? { source: expectedSource } : {}),
          ...(expectedBefore !== undefined ? { before: expectedBefore } : {}),
          ...(expectedBeforeId !== undefined ? { beforeId: expectedBeforeId } : {}),
        }),
      { query: true },
    );
  }

  /**
   * Page `notification.feed` (`kind: "notification"`) across the recent window
   * (default last 24h), deduplicating by notification ID and failing closed
   * (`unknown`) if the window is incomplete, unsorted, mismatched, or stalls.
   */
  static async recentNotifications(
    binding: ObjectBinding,
    options?: JobRecentNotificationsOptions,
  ): Promise<Answer<readonly JobNotificationEntry[]>> {
    const nowMs = options?.nowMs ?? Date.now();
    if (typeof nowMs !== 'number' || !Number.isInteger(nowMs) || !Number.isSafeInteger(nowMs)) {
      throw new TypeError('Invalid nowMs');
    }
    const sinceMs = options?.sinceMs ?? nowMs - 86_400_000;
    if (typeof sinceMs !== 'number' || !Number.isInteger(sinceMs) || !Number.isSafeInteger(sinceMs)) {
      throw new TypeError('Invalid sinceMs');
    }
    const maxPages = options?.maxPages ?? 5;
    if (!Number.isInteger(maxPages) || maxPages < 1 || maxPages > 20) {
      throw new TypeError('Invalid maxPages');
    }
    const pageSize = options?.pageSize ?? 200;
    if (!Number.isInteger(pageSize) || pageSize < 1 || pageSize > 200) {
      throw new TypeError('Invalid pageSize');
    }
    let pinnedSource: string | undefined;
    if (options?.source !== undefined) {
      if (!text(options.source, 256)) {
        throw new TypeError('Invalid notification feed source filter');
      }
      pinnedSource = options.source.trim();
    }
    const seen = new Map<string, JobNotificationEntry>();
    let before: number | undefined;
    let beforeId: string | undefined;
    let lastCallId = 'notification-feed';
    for (let pageIdx = 0; pageIdx < maxPages; pageIdx += 1) {
      const answer = await ScheduledJob.notificationFeed(binding, {
        limit: pageSize,
        ...(before !== undefined ? { before } : {}),
        ...(beforeId !== undefined ? { beforeId } : {}),
        ...(pinnedSource !== undefined ? { source: pinnedSource } : {}),
      });
      lastCallId = answer.callId;
      if (answer.state === 'refused' || answer.state === 'not_reached') {
        return answer;
      }
      if (answer.state !== 'done') {
        return { state: 'unknown', callId: answer.callId };
      }
      const page = answer.value;
      if (page.incomplete) {
        return { state: 'unknown', callId: answer.callId };
      }
      const known = seen.size;
      let oldest: number | null = null;
      for (const item of page.items) {
        if (!seen.has(item.id)) seen.set(item.id, item);
        if (oldest === null || item.when < oldest) oldest = item.when;
      }
      if (!page.hasMore || (oldest !== null && oldest < sinceMs)) {
        const filtered = [...seen.values()].filter(item => item.when >= sinceMs);
        return { state: 'done', callId: answer.callId, value: Object.freeze(filtered) };
      }
      if (seen.size === known || page.nextBefore === null || page.nextBeforeId === null) {
        return { state: 'unknown', callId: answer.callId };
      }
      const nextBefore = page.nextBefore;
      const nextBeforeId = page.nextBeforeId;
      if (
        before !== undefined &&
        (nextBefore > before ||
          (nextBefore === before && (beforeId === undefined || nextBeforeId >= beforeId)))
      ) {
        return { state: 'unknown', callId: answer.callId };
      }
      before = nextBefore;
      beforeId = nextBeforeId;
    }
    return { state: 'unknown', callId: lastCallId };
  }

  static create(
    binding: ObjectBinding,
    input: ScheduledJobCreateInput,
    callId?: string,
  ): Promise<Answer<ScheduledJobSnapshot>> {
    if (!record(input) || !text(input.name, 256)) {
      throw new TypeError('Missing scheduled job name');
    }
    const params = buildCreateParams(input as unknown as Record<string, unknown>);
    const root = new ScheduledJob(binding, { id: binding.daemonBootId });
    return root.call(
      ScheduledJob.createMethod,
      params,
      value => decodeWrappedJob(value),
      { callId },
    );
  }

  update(patch: ScheduledJobUpdateInput, callId?: string): Promise<Answer<ScheduledJobSnapshot>> {
    if (!record(patch)) throw new TypeError('Invalid scheduled job patch');
    const params = buildUpdateParams(this.id, patch as unknown as Record<string, unknown>);
    const expectedEnabled = typeof patch.enabled === 'boolean' ? patch.enabled : undefined;
    return this.call(
      ScheduledJob.updateMethod,
      params,
      value => decodeWrappedJob(value, this.id, expectedEnabled),
      { callId, allowBlank: ['message', 'target'] },
    );
  }

  pause(callId?: string): Promise<Answer<ScheduledJobSnapshot>> {
    return this.call(
      ScheduledJob.pauseMethod,
      { id: this.id },
      value => decodeWrappedJob(value, this.id, false),
      { callId },
    );
  }

  resume(callId?: string): Promise<Answer<ScheduledJobSnapshot>> {
    return this.call(
      ScheduledJob.resumeMethod,
      { id: this.id },
      value => decodeWrappedJob(value, this.id, true),
      { callId },
    );
  }

  delete(callId?: string): Promise<Answer<JobDeleteResult>> {
    return this.call(
      ScheduledJob.deleteMethod,
      { id: this.id },
      value => {
        if (!record(value) || typeof value.deleted !== 'boolean' || !text(value.id, 256)) {
          throw new TypeError('Invalid jobs.delete payload');
        }
        if (value.id.trim() !== this.id) {
          throw new TypeError('jobs.delete id mismatch');
        }
        return Object.freeze({ deleted: value.deleted, id: this.id });
      },
      { callId },
    );
  }

  runNow(callId?: string): Promise<Answer<JobRunNowResult>> {
    return this.call(
      ScheduledJob.runNowMethod,
      { id: this.id },
      value => {
        if (!record(value) || !text(value.id, 256) || !text(value.status, 64)) {
          throw new TypeError('Invalid jobs.runNow payload');
        }
        if (value.id.trim() !== this.id) {
          throw new TypeError('jobs.runNow id mismatch');
        }
        return Object.freeze({ id: this.id, status: value.status.trim() });
      },
      { callId },
    );
  }

  static setMuted(
    binding: ObjectBinding,
    source: string,
    agentId: string,
    enabled: boolean,
    callId?: string,
  ): Promise<Answer<JobMuteResult>> {
    if (!text(source, 256) || !text(agentId, 256) || typeof enabled !== 'boolean') {
      throw new TypeError('Invalid jobs.set_muted input');
    }
    const cleanSource = source.trim();
    const cleanAgentId = agentId.trim();
    const root = new ScheduledJob(binding, { id: binding.daemonBootId });
    return root.call(
      ScheduledJob.setMutedMethod,
      { source: cleanSource, agentId: cleanAgentId, enabled },
      value => {
        if (
          !record(value) ||
          !text(value.source, 256) ||
          !text(value.agentId, 256) ||
          typeof value.enabled !== 'boolean'
        ) {
          throw new TypeError('Invalid jobs.set_muted payload');
        }
        if (
          value.source.trim() !== cleanSource ||
          value.agentId.trim() !== cleanAgentId ||
          value.enabled !== enabled
        ) {
          throw new TypeError('jobs.set_muted confirmation mismatch');
        }
        return Object.freeze({
          source: cleanSource,
          agentId: cleanAgentId,
          enabled: value.enabled,
          mutedBy: nullableText(value.mutedBy, 256),
          mutedAt: nullableFinite(value.mutedAt),
        });
      },
      { callId },
    );
  }
}

function validOptionalJobFields(p: Data): boolean {
  if (p.kind !== undefined && (typeof p.kind !== 'string' || !JOB_KINDS.has(p.kind as JobKind))) return false;
  if (p.name !== undefined && !text(p.name, 256)) return false;
  if (p.target !== undefined && !boundedString(p.target, 256)) return false;
  if (p.delivery !== undefined && (typeof p.delivery !== 'string' || !JOB_DELIVERIES.has(p.delivery as JobDelivery))) return false;
  if (p.message !== undefined && !boundedString(p.message, 8192)) return false;
  if (p.scheduleKind !== undefined && !text(p.scheduleKind, 64)) return false;
  if (p.intervalSecs !== undefined && p.intervalSecs !== null && (typeof p.intervalSecs !== 'number' || !Number.isInteger(p.intervalSecs) || p.intervalSecs < 1)) return false;
  if (p.clockHour !== undefined && p.clockHour !== null && (typeof p.clockHour !== 'number' || !Number.isInteger(p.clockHour) || p.clockHour < 0 || p.clockHour > 23)) return false;
  if (p.clockMinute !== undefined && p.clockMinute !== null && (typeof p.clockMinute !== 'number' || !Number.isInteger(p.clockMinute) || p.clockMinute < 0 || p.clockMinute > 59)) return false;
  if (p.weekdays !== undefined && (!Array.isArray(p.weekdays) || !p.weekdays.every(w => text(w, 16)))) return false;
  if (p.runAtMs !== undefined && p.runAtMs !== null && (typeof p.runAtMs !== 'number' || !Number.isFinite(p.runAtMs))) return false;
  if (p.timeZone !== undefined && !boundedString(p.timeZone, 128)) return false;
  if (p.misfirePolicy !== undefined && (typeof p.misfirePolicy !== 'string' || !JOB_MISFIRE_POLICIES.has(p.misfirePolicy as JobMisfirePolicy))) return false;
  if (p.allowedActors !== undefined && (!Array.isArray(p.allowedActors) || !p.allowedActors.every(a => text(a, 256)))) return false;
  if (p.enabled !== undefined && typeof p.enabled !== 'boolean') return false;
  if (p.program !== undefined && !text(p.program, 1024)) return false;
  if (p.args !== undefined && (!Array.isArray(p.args) || !p.args.every(a => typeof a === 'string' && a.length <= 4096))) return false;
  if (p.cwd !== undefined && p.cwd !== null && !text(p.cwd, 4096)) return false;
  if (p.timeoutSecs !== undefined && (typeof p.timeoutSecs !== 'number' || !Number.isInteger(p.timeoutSecs) || p.timeoutSecs < 1 || p.timeoutSecs > 600)) return false;
  if (p.notifyWhen !== undefined && (typeof p.notifyWhen !== 'string' || !JOB_NOTIFY_WHEN.has(p.notifyWhen as JobNotifyWhen))) return false;
  if (p.maxEventsPerMinute !== undefined && (typeof p.maxEventsPerMinute !== 'number' || !Number.isInteger(p.maxEventsPerMinute) || p.maxEventsPerMinute < 1 || p.maxEventsPerMinute > 600)) return false;
  if (p.restartInitialBackoffMs !== undefined && (typeof p.restartInitialBackoffMs !== 'number' || !Number.isInteger(p.restartInitialBackoffMs) || p.restartInitialBackoffMs < 100 || p.restartInitialBackoffMs > 60_000)) return false;
  return true;
}

export function permitsJob(call: unknown, scope?: JobPermitScope): boolean {
  if (!exact(call, 'mode', 'method', 'params') || call.mode !== 'query') return false;
  if (call.method === ScheduledJob.listMethod) return exact(call.params);
  if (call.method === ScheduledJob.getMethod) {
    return exact(call.params, 'id') && text(call.params.id, 256);
  }
  if (call.method === ScheduledJob.runsMethod) {
    if (!record(call.params) || !hasOnlyKeys(call.params, ['id', 'limit']) || !text(call.params.id, 256)) {
      return false;
    }
    return (
      call.params.limit === undefined ||
      (typeof call.params.limit === 'number' &&
        Number.isInteger(call.params.limit) &&
        call.params.limit >= 1 &&
        call.params.limit <= 500)
    );
  }
  if (call.method === ScheduledJob.forAgentMethod) {
    return exact(call.params, 'agentId') && text(call.params.agentId, 256);
  }
  if (call.method === ScheduledJob.recentMessagesMethod) {
    if (
      !record(call.params) ||
      !hasOnlyKeys(call.params, ['source', 'agentId', 'limit']) ||
      !text(call.params.source, 256) ||
      !text(call.params.agentId, 256)
    ) {
      return false;
    }
    return (
      call.params.limit === undefined ||
      (typeof call.params.limit === 'number' &&
        Number.isInteger(call.params.limit) &&
        call.params.limit >= 1 &&
        call.params.limit <= 20)
    );
  }
  if (call.method === ScheduledJob.notificationFeedMethod) {
    if (
      !record(call.params) ||
      !hasOnlyKeys(call.params, ['kind', 'limit', 'before', 'beforeId', 'source']) ||
      call.params.kind !== 'notification'
    ) {
      return false;
    }
    if (
      call.params.limit !== undefined &&
      (typeof call.params.limit !== 'number' ||
        !Number.isInteger(call.params.limit) ||
        call.params.limit < 1 ||
        call.params.limit > 200)
    ) {
      return false;
    }
    if (
      call.params.before !== undefined &&
      (typeof call.params.before !== 'number' ||
        !Number.isInteger(call.params.before) ||
        !Number.isSafeInteger(call.params.before))
    ) {
      return false;
    }
    if (
      call.params.beforeId !== undefined &&
      (call.params.before === undefined || !text(call.params.beforeId, 512))
    ) {
      return false;
    }
    if (call.params.source !== undefined && !text(call.params.source, 256)) {
      return false;
    }
    return true;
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

  // jobs.create requires a separate one-use main-process confirmation bound to window, generation,
  // callId, and exact payload; keep renderer live.command create disabled until that exists.
  if (innerMethod === ScheduledJob.createMethod) {
    return false;
  }
  if (innerMethod === ScheduledJob.updateMethod) {
    if (
      !hasOnlyKeys(p, PERMITTED_UPDATE_KEYS) ||
      !text(p.id, 256) ||
      p.id !== p.id.trim() ||
      Object.keys(p).length <= 1 ||
      !validOptionalJobFields(p)
    ) {
      return false;
    }
    return scope.lookup('ScheduledJob', p.id)?.id === p.id;
  }
  if (
    innerMethod === ScheduledJob.pauseMethod ||
    innerMethod === ScheduledJob.resumeMethod ||
    innerMethod === ScheduledJob.deleteMethod ||
    innerMethod === ScheduledJob.runNowMethod
  ) {
    if (!exact(p, 'id') || !text(p.id, 256) || p.id !== p.id.trim()) return false;
    return scope.lookup('ScheduledJob', p.id)?.id === p.id;
  }
  if (innerMethod === ScheduledJob.setMutedMethod) {
    if (
      !exact(p, 'source', 'agentId', 'enabled') ||
      !text(p.source, 256) ||
      !text(p.agentId, 256) ||
      p.source !== p.source.trim() ||
      p.agentId !== p.agentId.trim() ||
      typeof p.enabled !== 'boolean'
    ) {
      return false;
    }
    const agent = scope.lookup('Agent', p.agentId);
    const pair = scope.lookup('JobSource', `${p.agentId}\0${p.source}`);
    return agent?.agentId === p.agentId && pair?.agentId === p.agentId && pair.source === p.source;
  }
  return false;
}
