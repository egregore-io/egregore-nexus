import { NexusObject, type Answer, type ObjectBinding } from '../src/object.mjs';
import { Me, permitsMe } from './me.mjs';
import { ScriptIdentity, permitsScriptIdentity } from './job.mjs';
import { Account, permitsAccount } from './account.mjs';
import { Program, permitsProgram } from './harness.mjs';
import { ScheduledJob, permitsJob } from './scheduled-job.mjs';
import { permitsMessage } from './message.mjs';
import { permitsQuestion } from './question.mjs';
import { permitsToolRight } from './tool-right.mjs';
export { NexusObject, Refusal, type Answer, type Completion, type ObjectBinding } from '../src/object.mjs';
export { Me, permitsMe, type OwnerMetadata, type OwnerProfileSnapshot, type OwnerProfileSummary } from './me.mjs';
export {
  ScriptIdentity,
  permitsScriptIdentity,
  type ScriptFingerprint,
  type ScriptIdentityActivity,
  type ScriptIdentitySnapshot,
} from './job.mjs';
export {
  ToolRight,
  canonicalToolRightTarget,
  permitsToolRight,
  type ToolRightAuditEntry,
  type ToolRightAuditResult,
  type ToolRightEffect,
  type ToolRightEffectiveProvider,
  type ToolRightEffectiveResult,
  type ToolRightEffectiveTool,
  type ToolRightEntry,
  type ToolRightGlobalProvider,
  type ToolRightGlobalResult,
  type ToolRightGlobalTool,
  type ToolRightListResult,
  type ToolRightMutationResult,
  type ToolRightPermitScope,
  type ToolRightResetResult,
  type ToolRightSetGlobalResult,
} from './tool-right.mjs';
export {
  Account,
  permitsAccount,
  type AccountListResult,
  type AccountLoginHarness,
  type AccountLoginHarnessEntry,
  type AccountLoginMode,
  type AccountLoginSnapshot,
  type AccountLoginStartInput,
  type AccountLoginState,
  type AccountPermitScope,
  type AccountRecord,
  type AccountRemovalPlan,
  type AgentProxyState,
} from './account.mjs';
export {
  Program,
  permitsProgram,
  type ProgramAvailabilityEntry,
  type ProgramAvailabilityResult,
  type ProgramLaunchability,
  type ProgramModelOption,
  type ProgramModelsResult,
  type ProgramSignedInState,
} from './harness.mjs';
export {
  ScheduledJob,
  permitsJob,
  type AgentJobSource,
  type AgentJobsResult,
  type JobDelivery,
  type JobDeleteResult,
  type JobKind,
  type JobMisfirePolicy,
  type JobMuteResult,
  type JobNotifyWhen,
  type JobPermitScope,
  type JobRecentMessage,
  type JobRecentMessagesResult,
  type JobRunNowResult,
  type ScheduledJobCreateInput,
  type ScheduledJobRun,
  type ScheduledJobSnapshot,
  type ScheduledJobUpdateInput,
} from './scheduled-job.mjs';
export {
  Message,
  permitsMessage,
  type DmRecencyPeer,
  type DmRecencyResult,
  type MessageEntry,
  type MessagePage,
  type MessageReceipt,
  type MessageSearchResult,
  type SeenResult,
  type UnreadScope,
} from './message.mjs';
export {
  Question,
  permitsQuestion,
  type ElicitationAnswerPayload,
  type PendingQuestionsResult,
  type PermissionAnswerPayload,
  type QuestionAnswerPayload,
  type QuestionAnswerReceipt,
  type QuestionSnapshot,
} from './question.mjs';

type Data = Record<string, unknown>;
const record = (v: unknown): v is Data => !!v && typeof v === 'object' && !Array.isArray(v);
const exact = (v: unknown, ...keys: string[]): v is Data =>
  record(v) && Object.keys(v).length === keys.length && keys.every(k => Object.hasOwn(v, k));
const text = (v: unknown): v is string => typeof v === 'string' && !!v.trim() && v.length <= 1024;
const receipt = (value: unknown) => {
  if (!record(value)) throw new TypeError('Missing command receipt');
  return value;
};

import { Thread } from './thread.mjs';
export { Thread };

const healthReasons = [
  'delivery_stalled', 'quota_exhausted', 'process_dead', 'external_holder',
  'backend_unavailable', 'input_unresponsive', 'prompt_not_ready', 'inconsistent_state',
] as const;

export type AgentHealthReason = typeof healthReasons[number];
export type AgentHealth = Readonly<{
  state: 'healthy' | 'unhealthy' | 'unknown';
  reasons: readonly AgentHealthReason[];
  pendingDeliveries?: number;
  previousBuild?: boolean;
}>;
export type AgentSnapshot = Data & {
  agentId: string; name: string; sessionId?: string | null; health?: AgentHealth;
};
export type AgentRoster = Data & { agents: (AgentSnapshot & { health: AgentHealth })[] };
const unknownHealth: AgentHealth = Object.freeze({ state: 'unknown', reasons: Object.freeze([]) });
export type AgentStart = {
  kind: string; name?: string; cwd?: string; project?: string; role?: string;
  initialPrompt?: string; headless?: boolean; returnWhenStarting?: boolean;
  model?: string; effort?: string; launchConfig?: Data;
};

function validStart(p: Data): boolean {
  if (!text(p.kind)) return false;
  if (Object.hasOwn(p, 'name')) {
    if (!text(p.name) || p.name !== p.name.trim() || p.name.startsWith('a_') || p.identityPolicy !== 'freshName') return false;
  } else if (Object.hasOwn(p, 'identityPolicy')) return false;
  return Object.entries(p).every(([key, value]) => {
    if (key === 'identityPolicy') return value === 'freshName';
    if (key === 'headless' || key === 'returnWhenStarting') return typeof value === 'boolean';
    if (key === 'launchConfig') return record(value) && Object.entries(value).every(([field, item]) =>
      field === 'standingInstructions' ? typeof item === 'string' :
        (field === 'skills' || field === 'mcpServers') && record(item) &&
        Object.entries(item).every(([name, enabled]) => text(name) && typeof enabled === 'boolean'));
    return ['kind', 'name', 'cwd', 'project', 'role', 'initialPrompt', 'model', 'effort'].includes(key) &&
      typeof value === 'string' && !!value.trim();
  });
}

export class Agent extends NexusObject {
  static readonly roster = 'agents.roster';
  static readonly prompt = 'chat.prompt';
  static readonly startMethod = 'agent.spawn';
  static readonly resumeMethod = 'agent.resume';
  static readonly stopMethod = 'agent.stop';
  readonly sessionId: string | null;
  readonly name: string;
  readonly health: AgentHealth;
  constructor(binding: ObjectBinding, snapshot: AgentSnapshot) {
    super(binding, snapshot.agentId);
    this.sessionId = snapshot.sessionId ?? null;
    this.name = snapshot.name;
    this.health = Agent.decodeHealth(snapshot.health);
    Object.freeze(this);
  }
  /** Decode the health field on a roster row or live.agent_health update.
   * Older daemons omit it. Unknown never means a successful health check. */
  static decodeHealth(value: unknown): AgentHealth {
    if (!record(value)) return unknownHealth;
    const { state, reasons, pendingDeliveries, previousBuild } = value;
    if ((state !== 'healthy' && state !== 'unhealthy') ||
        !Array.isArray(reasons) || reasons.length > healthReasons.length ||
        (state === 'healthy') !== (reasons.length === 0) ||
        !reasons.every(reason => healthReasons.includes(reason)) ||
        new Set(reasons).size !== reasons.length) return unknownHealth;
    if (pendingDeliveries !== undefined &&
        (!reasons.includes('delivery_stalled') || typeof pendingDeliveries !== 'number' ||
         !Number.isSafeInteger(pendingDeliveries) || pendingDeliveries < 0)) return unknownHealth;
    if (previousBuild !== undefined && typeof previousBuild !== 'boolean') return unknownHealth;
    return Object.freeze({
      state,
      reasons: Object.freeze([...reasons]),
      ...(pendingDeliveries !== undefined ? { pendingDeliveries } : {}),
      ...(previousBuild !== undefined ? { previousBuild } : {}),
    });
  }
  static list(binding: ObjectBinding): Promise<Answer<AgentRoster>> {
    const collection = new Agent(binding, { agentId: binding.daemonBootId, name: '' });
    return collection.call(Agent.roster, {}, Agent.decodeRoster, { query: true });
  }
  static decodeRoster(value: unknown): AgentRoster {
    // The live stream has its own epoch. The transport independently fences the IPC boot.
    if (!record(value) || !text(value.daemonBootId) || !record(value.livePosition) ||
        value.livePosition.bootId !== value.daemonBootId || !Array.isArray(value.agents) ||
        !value.agents.every(row => record(row) && text(row.agentId) && typeof row.name === 'string' &&
          (row.sessionId == null || text(row.sessionId)))) throw new TypeError('Invalid roster');
    return {
      ...value,
      agents: value.agents.map(row => ({ ...row, health: Agent.decodeHealth(row.health) })),
    };
  }
  static start(binding: ObjectBinding, input: AgentStart, callId: string = crypto.randomUUID()): Promise<Answer<Data>> {
    const params = { ...input, ...(input.name !== undefined ? { identityPolicy: 'freshName' } : {}) };
    if (!validStart(params)) return Promise.resolve({ state: 'refused', callId, reason: 'Invalid agent launch' });
    const collection = new Agent(binding, { agentId: binding.daemonBootId, name: '' });
    return collection.call(Agent.startMethod, params, value => {
      const row = receipt(value);
      if (!text(row.sessionId)) throw new TypeError('Missing launch session');
      return row;
    }, { callId });
  }
  resume(callId: string = crypto.randomUUID()): Promise<Answer<unknown>> {
    if (!text(this.sessionId)) return Promise.resolve({ state: 'not_reached', callId });
    const sessionId = this.sessionId;
    return this.call(Agent.resumeMethod, { sessionId }, value => {
      const row = receipt(value);
      if (row.sessionId !== sessionId) throw new TypeError('Unexpected resumed session');
      return row;
    }, { callId });
  }
  send(message: string, clientMessageId: string = crypto.randomUUID()): Promise<Answer<Data>> {
    return this.call(Agent.prompt, { name: this.name, agentId: this.id, expectedSessionId: this.sessionId,
      text: message, clientMessageId }, receipt, { callId: clientMessageId });
  }
  stop(callId: string = crypto.randomUUID()): Promise<Answer<unknown>> {
    return this.call(Agent.stopMethod, { agentId: this.id, sessionId: this.sessionId }, value => value, { callId });
  }
}

type Scope = { capabilities: readonly string[]; lookup(kind: string, id: string): Data | undefined };
export function permits(call: unknown, scope: Scope): boolean {
  if (permitsMe(call) || permitsScriptIdentity(call)) return true;
  if (permitsAccount(call, scope) || permitsProgram(call)) return true;
  if (permitsJob(call, scope)) return true;
  if (permitsToolRight(call, scope)) return true;
  if (!exact(call, 'mode', 'method', 'params') || call.mode !== 'query') return false;
  if (permitsMessage(call, scope) || permitsQuestion(call, scope)) return true;
  const target = call.params;
  if (call.method === Agent.roster) return exact(target);
  if (call.method !== 'live.command' || !exact(target, 'callId', 'method', 'params') || !text(target.callId)) return false;
  const p = target.params;
  if (target.method === Thread.renameMethod) {
    if (!scope.capabilities.includes(Thread.renameCapability)) return false;
    if (!exact(p, 'expectedThreadId', 'name', 'newName') || !text(p.expectedThreadId) || !text(p.name) || !text(p.newName)) return false;
    const row = scope.lookup('Thread', p.expectedThreadId);
    return row?.threadId === p.expectedThreadId && row.name === p.name;
  }
  if (!record(p)) return false;
  if (target.method === Agent.startMethod) {
    if (!validStart(p) || !text(p.kind)) return false;
    const program = scope.lookup('Program', p.kind);
    return program?.kind === p.kind && program.installed === true && record(program.launchable) &&
      program.launchable[p.headless ? 'headless' : 'headed'] === true;
  }
  if (target.method === Agent.resumeMethod) {
    if (!exact(p, 'sessionId') || !text(p.sessionId)) return false;
    const session = scope.lookup('AgentSession', p.sessionId);
    return session?.sessionId === p.sessionId && text(session.agentId);
  }
  if (!text(p.agentId)) return false;
  const agent = scope.lookup('Agent', p.agentId);
  if (agent?.agentId !== p.agentId || !text(agent.sessionId)) return false;
  if (target.method === Agent.stopMethod) return exact(p, 'agentId', 'sessionId') && agent.sessionId === p.sessionId;
  return target.method === Agent.prompt && exact(p, 'agentId', 'name', 'expectedSessionId', 'text', 'clientMessageId') &&
    agent.name === p.name && agent.sessionId === p.expectedSessionId && target.callId === p.clientMessageId &&
    typeof p.text === 'string' && !!p.text.trim();
}
export { Storage, type StorageEntry, type StorageSnapshot } from './storage.mjs';
