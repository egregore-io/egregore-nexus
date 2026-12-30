import { NexusObject, type Answer, type ObjectBinding } from '../src/object.mjs';

type Data = Record<string, unknown>;
type Scope = { capabilities: readonly string[]; lookup(kind: string, id: string): Data | undefined };

const record = (v: unknown): v is Data => !!v && typeof v === 'object' && !Array.isArray(v);
const text = (v: unknown, max = 1024): v is string => typeof v === 'string' && !!v.trim() && v.length <= max;
const onlyKeys = (v: Data, allowed: readonly string[]): boolean =>
  Object.keys(v).every(key => allowed.includes(key));

export type QuestionSnapshot = Data & {
  requestId: string;
  sessionId?: string | null;
};

export type PendingQuestionsResult = Data & {
  ok: true;
  items: QuestionSnapshot[];
};

export type QuestionAnswerPayload = Data;

function isQuestionSnapshot(value: unknown): value is QuestionSnapshot {
  return record(value)
    && text(value.requestId, 512)
    && (value.sessionId == null || text(value.sessionId, 256));
}

function decodePendingQuestions(value: unknown): PendingQuestionsResult {
  if (!record(value) || value.ok !== true || !Array.isArray(value.items)
      || !value.items.every(isQuestionSnapshot)) {
    throw new TypeError('Invalid pending questions response');
  }
  return { ...value, ok: true, items: value.items };
}

function decodeQuestionAnswer(value: unknown): Data {
  if (!record(value)) throw new TypeError('Invalid question answer receipt');
  return value;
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
    return collection.call(Question.pendingMethod, params, decodePendingQuestions, { query: true });
  }

  answer(
    payload: QuestionAnswerPayload,
    options: { reason?: string; callId?: string } = {},
  ): Promise<Answer<Data>> {
    const callId = options.callId ?? crypto.randomUUID();
    const params: Data = {
      sessionId: this.sessionId,
      requestId: this.id,
      payload,
    };
    if (options.reason !== undefined) params.reason = options.reason;
    return this.call(Question.answerMethod, params, decodeQuestionAnswer, { callId });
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
  if (!text(target.callId, 256) || target.method !== Question.answerMethod || !record(target.params)) {
    return false;
  }
  const p = target.params;
  if (!onlyKeys(p, ['sessionId', 'requestId', 'payload', 'reason'])) return false;
  if (!text(p.sessionId, 256) || !text(p.requestId, 512) || !record(p.payload)) return false;
  if (p.reason !== undefined && !text(p.reason, 4096)) return false;
  const row = scope.lookup('Question', p.requestId);
  return row?.requestId === p.requestId && row.sessionId === p.sessionId;
}
