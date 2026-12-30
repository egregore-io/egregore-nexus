import { NexusObject, Refusal, type Answer, type ObjectBinding } from '../src/object.mjs';

type Data = Record<string, unknown>;
type Scope = { capabilities: readonly string[]; lookup(kind: string, id: string): Data | undefined };

const record = (v: unknown): v is Data => !!v && typeof v === 'object' && !Array.isArray(v);
const exact = (v: unknown, ...keys: string[]): v is Data =>
  record(v) && Object.keys(v).length === keys.length && keys.every(k => Object.hasOwn(v, k));
const text = (v: unknown, max = 1024): v is string => typeof v === 'string' && !!v.trim() && v.length <= max;
const positiveInt = (v: unknown): v is number => typeof v === 'number' && Number.isSafeInteger(v) && v > 0;
const finiteNumber = (v: unknown): v is number => typeof v === 'number' && Number.isFinite(v);
const onlyKeys = (v: Data, allowed: readonly string[]): boolean =>
  Object.keys(v).every(key => allowed.includes(key));

export type MessageEntry = Data & {
  messageId: string;
  from: string;
  when: number;
  body: string;
};

export type MessagePage = Data & {
  daemonBootId: string;
  items: MessageEntry[];
  hasMore: boolean;
  nextBefore?: string | null;
  nextAfter?: string | null;
};

export type MessageSearchResult = Data & {
  daemonBootId: string;
  hits: Data[];
};

export type DmRecencyPeer = Data & {
  name: string;
  when: number;
};

export type DmRecencyResult = Data & {
  daemonBootId: string;
  peers: DmRecencyPeer[];
};

export type MessageReceipt = Data & {
  messageId: string;
};

export type UnreadScope = 'thread' | 'dm' | 'agent' | 'topic';

export type SeenResult = Data & {
  ok: true;
  scope: UnreadScope;
  target: string;
  seenAt: number;
};

const UNREAD_SCOPES: readonly UnreadScope[] = ['thread', 'dm', 'agent', 'topic'];

function isMessageEntry(value: unknown): value is MessageEntry {
  return record(value)
    && text(value.messageId, 512)
    && typeof value.from === 'string'
    && finiteNumber(value.when)
    && typeof value.body === 'string';
}

function decodeMessageRead(expectedId: string, value: unknown): MessageEntry {
  if (!record(value)) throw new TypeError('Invalid message response');
  const row = record(value.message) ? value.message : value;
  const messageId = text(row.messageId, 512) ? row.messageId : text(row.id, 512) ? row.id : null;
  const when = finiteNumber(row.when) ? row.when : finiteNumber(row.createdAt) ? row.createdAt : null;
  if (!messageId || messageId !== expectedId || typeof row.from !== 'string' || when === null || typeof row.body !== 'string') {
    throw new TypeError('Invalid or mismatched message entry');
  }
  return { ...row, messageId, from: row.from, when, body: row.body };
}

function decodeLiveEpoch(value: unknown, label: string): Data & { daemonBootId: string } {
  // The live stream has its own epoch; transport independently fences the IPC boot.
  if (!record(value) || !text(value.daemonBootId) || !record(value.livePosition)
      || value.livePosition.bootId !== value.daemonBootId) {
    throw new TypeError(`Invalid ${label}`);
  }
  return { ...value, daemonBootId: value.daemonBootId };
}

function decodeMessagePage(value: unknown): MessagePage {
  const base = decodeLiveEpoch(value, 'DM history page');
  if (!Array.isArray(base.items) || typeof base.hasMore !== 'boolean' || !base.items.every(isMessageEntry)) {
    throw new TypeError('Invalid DM history page');
  }
  return { ...base, items: base.items, hasMore: base.hasMore };
}

function decodeSearch(value: unknown): MessageSearchResult {
  const base = decodeLiveEpoch(value, 'message search result');
  if (!Array.isArray(base.hits) || !base.hits.every(record)) {
    throw new TypeError('Invalid message search result');
  }
  return { ...base, hits: base.hits };
}

function decodeDmRecency(value: unknown): DmRecencyResult {
  const base = decodeLiveEpoch(value, 'DM recency result');
  if (!Array.isArray(base.peers)
      || !base.peers.every(row => record(row) && text(row.name, 256) && finiteNumber(row.when))) {
    throw new TypeError('Invalid DM recency result');
  }
  return { ...base, peers: base.peers };
}

function decodeReceipt(value: unknown): MessageReceipt {
  if (!record(value) || !text(value.messageId, 512)) throw new TypeError('Missing message receipt');
  return { ...value, messageId: value.messageId };
}

function decodeSeen(expectedScope: UnreadScope, expectedTarget: string, value: unknown): SeenResult {
  if (!record(value) || value.ok !== true || typeof value.scope !== 'string'
      || !text(value.target, 512) || !finiteNumber(value.seenAt)) {
    throw new TypeError('Invalid unread seen result');
  }
  const scope = value.scope.trim().toLowerCase();
  const target = value.target.trim();
  if (!(UNREAD_SCOPES as readonly string[]).includes(scope)
      || scope !== expectedScope.trim().toLowerCase()
      || target !== expectedTarget.trim()) {
    throw new TypeError('Mismatched unread seen result');
  }
  return { ...value, ok: true, scope: scope as UnreadScope, target, seenAt: value.seenAt };
}

function decodeNotificationReceipt(value: unknown): MessageReceipt {
  if (!record(value)) throw new TypeError('Missing notification receipt');
  if (value.status === 'muted_for_agent') throw new Refusal('Notification is muted for this agent');
  if (!text(value.messageId, 512)) throw new TypeError('Missing notification messageId');
  return { ...value, messageId: value.messageId };
}

export class Message extends NexusObject {
  static readonly readMethod = 'messages.read';
  static readonly searchMethod = 'messages.search';
  static readonly dmHistoryMethod = 'dm.history';
  static readonly dmRecencyMethod = 'dm.recency';
  static readonly dmMethod = 'message.dm';
  static readonly postMethod = 'message.post';
  static readonly seenMethod = 'unread.seen';
  static readonly notifyMethod = 'notification.send';
  static readonly boardSource = 'lens.action-board';

  constructor(binding: ObjectBinding, snapshot: { messageId: string }) {
    super(binding, snapshot.messageId);
    Object.freeze(this);
  }

  read(): Promise<Answer<MessageEntry>> {
    return this.call(Message.readMethod, { id: this.id }, value => decodeMessageRead(this.id, value), { query: true });
  }

  static search(
    binding: ObjectBinding,
    query: string,
    options: { limit?: number; thread?: string; topic?: string; with?: string; since?: number } = {},
  ): Promise<Answer<MessageSearchResult>> {
    const collection = new Message(binding, { messageId: binding.daemonBootId });
    const params: Data = { query };
    if (options.limit !== undefined) params.limit = options.limit;
    if (options.thread !== undefined) params.thread = options.thread;
    if (options.topic !== undefined) params.topic = options.topic;
    if (options.with !== undefined) params.with = options.with;
    if (options.since !== undefined) params.since = options.since;
    return collection.call(Message.searchMethod, params, decodeSearch, { query: true });
  }

  static dmHistory(
    binding: ObjectBinding,
    peer: string,
    options: { agentId?: string; me?: string; project?: string; limit?: number; before?: string; after?: string } = {},
  ): Promise<Answer<MessagePage>> {
    const collection = new Message(binding, { messageId: binding.daemonBootId });
    const params: Data = { peer };
    if (options.agentId !== undefined) params.agentId = options.agentId;
    if (options.me !== undefined) params.me = options.me;
    if (options.project !== undefined) params.project = options.project;
    if (options.limit !== undefined) params.limit = options.limit;
    if (options.before !== undefined) params.before = options.before;
    if (options.after !== undefined) params.after = options.after;
    return collection.call(Message.dmHistoryMethod, params, decodeMessagePage, { query: true });
  }

  static dmRecency(
    binding: ObjectBinding,
    options: { me?: string; project?: string; limit?: number } = {},
  ): Promise<Answer<DmRecencyResult>> {
    const collection = new Message(binding, { messageId: binding.daemonBootId });
    const params: Data = {};
    if (options.me !== undefined) params.me = options.me;
    if (options.project !== undefined) params.project = options.project;
    if (options.limit !== undefined) params.limit = options.limit;
    return collection.call(Message.dmRecencyMethod, params, decodeDmRecency, { query: true });
  }

  static dm(
    binding: ObjectBinding,
    target: { agentId?: string; name?: string },
    body: string,
    options: { idempotencyKey?: string; mention?: string[]; metadata?: Data } = {},
  ): Promise<Answer<MessageReceipt>> {
    const collection = new Message(binding, { messageId: target.agentId ?? binding.daemonBootId });
    const idempotencyKey = options.idempotencyKey ?? crypto.randomUUID();
    const params: Data = { body, mention: options.mention ?? [], idempotencyKey };
    if (target.agentId !== undefined) params.agentId = target.agentId;
    if (target.name !== undefined) params.name = target.name;
    if (options.metadata !== undefined) params.metadata = options.metadata;
    return collection.call(Message.dmMethod, params, decodeReceipt, { callId: idempotencyKey });
  }

  static post(
    binding: ObjectBinding,
    thread: string,
    body: string,
    options: { expectedThreadId?: string; idempotencyKey?: string; mention?: string[]; metadata?: Data } = {},
  ): Promise<Answer<MessageReceipt>> {
    const collection = new Message(binding, { messageId: options.expectedThreadId ?? binding.daemonBootId });
    const idempotencyKey = options.idempotencyKey ?? crypto.randomUUID();
    const params: Data = { thread, body, mention: options.mention ?? [], idempotencyKey };
    if (options.expectedThreadId !== undefined) params.expectedThreadId = options.expectedThreadId;
    if (options.metadata !== undefined) params.metadata = options.metadata;
    return collection.call(Message.postMethod, params, decodeReceipt, { callId: idempotencyKey });
  }

  static notifyBoard(
    binding: ObjectBinding,
    input: { agentId: string; body: string; idempotencyKey: string },
  ): Promise<Answer<MessageReceipt>> {
    const collection = new Message(binding, { messageId: input.agentId });
    return collection.call(
      Message.notifyMethod,
      {
        target: { kind: 'agent', agentId: input.agentId },
        source: Message.boardSource,
        body: input.body,
        idempotencyKey: input.idempotencyKey,
      },
      decodeNotificationReceipt,
      { command: true, callId: input.idempotencyKey },
    );
  }

  static seen(
    binding: ObjectBinding,
    input: {
      scope: UnreadScope;
      target: string;
      threadId?: string;
      lastMessageId?: string;
      lastAt?: number;
      messageIds?: string[];
    },
    callId: string = crypto.randomUUID(),
  ): Promise<Answer<SeenResult>> {
    const scope = input.scope;
    const target = input.target;
    const threadId = input.threadId;
    const collection = new Message(binding, { messageId: threadId ?? binding.daemonBootId });
    const params: Data = { scope, target };
    if (threadId !== undefined) params.threadId = threadId;
    if (input.lastMessageId !== undefined) params.lastMessageId = input.lastMessageId;
    if (input.lastAt !== undefined) params.lastAt = input.lastAt;
    if (input.messageIds !== undefined) params.messageIds = [...input.messageIds];
    return collection.call(
      Message.seenMethod,
      params,
      value => decodeSeen(scope, target, value),
      { callId },
    );
  }
}

export function permitsMessage(call: Data, scope: Scope): boolean {
  const target = call.params;
  if (!record(target)) return false;

  if (call.method === Message.readMethod) {
    return onlyKeys(target, ['id']) && text(target.id, 512);
  }
  if (call.method === Message.searchMethod) {
    return onlyKeys(target, ['query', 'limit', 'thread', 'topic', 'with', 'since'])
      && text(target.query, 1024)
      && (target.limit === undefined || positiveInt(target.limit))
      && (target.thread === undefined || text(target.thread, 256))
      && (target.topic === undefined || text(target.topic, 256))
      && (target.with === undefined || text(target.with, 256))
      && (target.since === undefined || finiteNumber(target.since));
  }
  if (call.method === Message.dmHistoryMethod) {
    return onlyKeys(target, ['peer', 'agentId', 'me', 'project', 'limit', 'before', 'after'])
      && text(target.peer, 256)
      && (target.agentId === undefined || text(target.agentId, 256))
      && (target.me === undefined || text(target.me, 256))
      && (target.project === undefined || text(target.project, 256))
      && (target.limit === undefined || positiveInt(target.limit))
      && (target.before === undefined || text(target.before, 512))
      && (target.after === undefined || text(target.after, 512))
      && !(target.before !== undefined && target.after !== undefined);
  }
  if (call.method === Message.dmRecencyMethod) {
    return onlyKeys(target, ['me', 'project', 'limit'])
      && (target.me === undefined || text(target.me, 256))
      && (target.project === undefined || text(target.project, 256))
      && (target.limit === undefined || positiveInt(target.limit));
  }

  if (call.method !== 'live.command') return false;
  if (!exact(target, 'callId', 'method', 'params') || !text(target.callId, 256)
      || typeof target.method !== 'string' || !record(target.params)) {
    return false;
  }
  const p = target.params;

  if (target.method === Message.dmMethod) {
    // Window DMs must pin a granted Agent identity; name-only resolution belongs to trusted host callers.
    if (!onlyKeys(p, ['agentId', 'name', 'body', 'mention', 'idempotencyKey', 'metadata'])) return false;
    if (!text(p.agentId, 256) || !text(p.body, 200000) || !text(p.idempotencyKey, 256)
        || p.idempotencyKey !== target.callId) {
      return false;
    }
    if (!Array.isArray(p.mention) || !p.mention.every(m => text(m, 256))) return false;
    if (p.metadata !== undefined && !record(p.metadata)) return false;
    const agent = scope.lookup('Agent', p.agentId);
    if (!agent || agent.agentId !== p.agentId) return false;
    if (p.name !== undefined && (!text(p.name, 256) || agent.name !== p.name)) return false;
    return true;
  }

  if (target.method === Message.postMethod) {
    // Window posts must pin a granted Thread identity; name-only resolution belongs to trusted host callers.
    if (!onlyKeys(p, ['thread', 'expectedThreadId', 'body', 'mention', 'idempotencyKey', 'metadata'])) return false;
    if (!text(p.thread, 256) || !text(p.expectedThreadId, 256) || !text(p.body, 200000)
        || !text(p.idempotencyKey, 256) || p.idempotencyKey !== target.callId) {
      return false;
    }
    if (!Array.isArray(p.mention) || !p.mention.every(m => text(m, 256))) return false;
    if (p.metadata !== undefined && !record(p.metadata)) return false;
    const row = scope.lookup('Thread', p.expectedThreadId);
    return row?.threadId === p.expectedThreadId && row.name === p.thread;
  }

  if (target.method === Message.seenMethod) {
    if (!onlyKeys(p, ['scope', 'target', 'threadId', 'lastMessageId', 'lastAt', 'messageIds'])) return false;
    if (typeof p.scope !== 'string' || !(UNREAD_SCOPES as readonly string[]).includes(p.scope)) return false;
    if (!text(p.target, 512)) return false;
    if (p.threadId !== undefined && !text(p.threadId, 256)) return false;
    if (p.lastMessageId !== undefined && !text(p.lastMessageId, 512)) return false;
    if (p.lastAt !== undefined && !finiteNumber(p.lastAt)) return false;
    if (p.messageIds !== undefined && (!Array.isArray(p.messageIds) || !p.messageIds.every(id => text(id, 512)))) {
      return false;
    }
    if (p.scope === 'thread') {
      if (!text(p.threadId, 256)) return false;
      const row = scope.lookup('Thread', p.threadId);
      return row?.threadId === p.threadId && (row.name === p.target || row.threadId === p.target);
    }
    if (p.scope === 'dm' || p.scope === 'agent') {
      const agent = scope.lookup('Agent', p.target);
      return agent?.agentId === p.target;
    }
    return false;
  }

  return false;
}
