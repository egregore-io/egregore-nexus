import { NexusObject, type Answer, type ObjectBinding } from '../src/object.mjs';

type Data = Record<string, unknown>;
type Scope = { capabilities: readonly string[]; lookup(kind: string, id: string): Data | undefined };

const record = (v: unknown): v is Data => !!v && typeof v === 'object' && !Array.isArray(v);
const exact = (v: unknown, ...keys: string[]): v is Data =>
  record(v) && Object.keys(v).length === keys.length && keys.every(k => Object.hasOwn(v, k));
const text = (v: unknown, max = 1024): v is string => typeof v === 'string' && !!v.trim() && v.length <= max;
const nonNegativeInt = (v: unknown): v is number =>
  typeof v === 'number' && Number.isSafeInteger(v) && v >= 0;
const onlyKeys = (v: Data, allowed: readonly string[]): boolean =>
  Object.keys(v).every(key => allowed.includes(key));

export type QuestionSnapshot = Data & {
  requestId: string;
  sessionId?: string | null;
  method?: string | null;
  runtimeId?: string | null;
};

export type PendingQuestionsResult = Data & {
  ok: true;
  items: QuestionSnapshot[];
};

export type PermissionAnswerPayload = {
  method: 'session/request_permission';
  runtimeId: string;
  outcome: unknown;
};

export type ElicitationAnswerPayload = {
  method: 'elicitation/create';
  runtimeId: string;
  action: string;
  content?: unknown;
};

export type QuestionAnswerPayload = PermissionAnswerPayload | ElicitationAnswerPayload;

export type QuestionAnswerReceipt = Data & {
  requestId: string;
  state: string;
  resolvedBy: string;
  settledAtMs: number;
  selectedOptionId?: string;
  reason?: string;
};

function isQuestionSnapshot(value: unknown): value is QuestionSnapshot {
  return record(value)
    && text(value.requestId, 512)
    && (value.sessionId == null || text(value.sessionId, 256))
    && (value.method == null || text(value.method, 128))
    && (value.runtimeId == null || text(value.runtimeId, 256));
}

function isDecisionReplyPayload(value: unknown): value is QuestionAnswerPayload {
  if (!record(value)) return false;
  if (value.method === 'session/request_permission') {
    return onlyKeys(value, ['method', 'runtimeId', 'outcome'])
      && text(value.runtimeId, 256)
      && value.outcome !== undefined;
  }
  if (value.method === 'elicitation/create') {
    return onlyKeys(value, ['method', 'runtimeId', 'action', 'content'])
      && text(value.runtimeId, 256)
      && text(value.action, 64);
  }
  return false;
}

function decodePendingQuestions(value: unknown, expectedSessionId?: string): PendingQuestionsResult {
  if (!record(value) || value.ok !== true || !Array.isArray(value.items)
      || !value.items.every(isQuestionSnapshot)) {
    throw new TypeError('Invalid pending questions response');
  }
  if (expectedSessionId !== undefined && value.items.some(row => row.sessionId !== expectedSessionId)) {
    throw new TypeError('Pending questions response violated session filter');
  }
  return { ...value, ok: true, items: value.items };
}

function decodeQuestionAnswer(expectedRequestId: string, value: unknown): QuestionAnswerReceipt {
  if (!record(value)
      || value.requestId !== expectedRequestId
      || !text(value.state, 64)
      || !text(value.resolvedBy, 128)
      || !nonNegativeInt(value.settledAtMs)
      || (value.selectedOptionId !== undefined && !text(value.selectedOptionId, 256))
      || (value.reason !== undefined && typeof value.reason !== 'string')) {
    throw new TypeError('Invalid or mismatched question answer receipt');
  }
  return {
    ...value,
    requestId: value.requestId,
    state: value.state,
    resolvedBy: value.resolvedBy,
    settledAtMs: value.settledAtMs,
  };
}

export class Question extends NexusObject {
  static readonly pendingMethod = 'questions.pending';
  static readonly answerMethod = 'question.answer';
  static readonly decodePending = decodePendingQuestions;

  readonly sessionId: string;

  constructor(binding: ObjectBinding, snapshot: { requestId: string; sessionId: string }) {
    super(binding, snapshot.requestId);
    if (!text(snapshot.sessionId, 256)) throw new TypeError('Missing question session identity');
    this.sessionId = snapshot.sessionId;
    Object.freeze(this);
  }

  static pending(
    binding: ObjectBinding,
    options: { sessionId?: string } = {},
  ): Promise<Answer<PendingQuestionsResult>> {
    const collection = new Question(binding, {
      requestId: binding.daemonBootId,
      sessionId: binding.daemonBootId,
    });
    const params: Data = {};
    if (options.sessionId !== undefined) params.sessionId = options.sessionId;
    return collection.call(
      Question.pendingMethod,
      params,
      value => decodePendingQuestions(value, options.sessionId),
      { query: true },
    );
  }

  answer(
    payload: QuestionAnswerPayload,
    options: { reason?: string; callId?: string } = {},
  ): Promise<Answer<QuestionAnswerReceipt>> {
    const callId = options.callId ?? crypto.randomUUID();
    const params: Data = {
      sessionId: this.sessionId,
      requestId: this.id,
      payload,
    };
    if (options.reason !== undefined) params.reason = options.reason;
    return this.call(
      Question.answerMethod,
      params,
      value => decodeQuestionAnswer(this.id, value),
      { callId },
    );
  }
}

export function permitsQuestion(call: Data, scope: Scope): boolean {
  const target = call.params;
  if (!record(target)) return false;

  if (call.method === Question.pendingMethod) {
    return onlyKeys(target, ['sessionId'])
      && (target.sessionId === undefined || text(target.sessionId, 256));
  }

  if (call.method !== 'live.command') return false;
  if (!exact(target, 'callId', 'method', 'params') || !text(target.callId, 256)
      || target.method !== Question.answerMethod || !record(target.params)) {
    return false;
  }
  const p = target.params;
  if (!onlyKeys(p, ['sessionId', 'requestId', 'payload', 'reason'])) return false;
  if (!text(p.sessionId, 256) || !text(p.requestId, 512) || !isDecisionReplyPayload(p.payload)) return false;
  if (p.reason !== undefined && !text(p.reason, 4096)) return false;
  const row = scope.lookup('Question', p.requestId);
  if (!row || row.requestId !== p.requestId || row.sessionId !== p.sessionId) return false;
  if (text(row.method, 128) && row.method !== p.payload.method) return false;
  if (text(row.runtimeId, 256) && row.runtimeId !== p.payload.runtimeId) return false;
  return true;
}
