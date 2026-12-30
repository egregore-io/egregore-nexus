import { NexusObject, type Answer, type ObjectBinding } from '../src/object.mjs';
import { Me, permitsMe } from './me.mjs';
import { ScriptIdentity, permitsScriptIdentity } from './job.mjs';
import { Account, permitsAccount } from './account.mjs';
import { Program, permitsProgram } from './harness.mjs';
import { ScheduledJob, permitsJob } from './scheduled-job.mjs';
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

export type AgentSnapshot = Data & { agentId: string; name: string; sessionId?: string | null };
export class Agent extends NexusObject {
  static readonly roster = 'agents.roster';
  static readonly prompt = 'chat.prompt';
  static readonly stopMethod = 'agent.stop';
  readonly sessionId: string | null;
  readonly name: string;
  constructor(binding: ObjectBinding, snapshot: AgentSnapshot) {
    super(binding, snapshot.agentId);
    this.sessionId = snapshot.sessionId ?? null;
    this.name = snapshot.name;
    Object.freeze(this);
  }
  static list(binding: ObjectBinding): Promise<Answer<Data & { agents: AgentSnapshot[] }>> {
    const collection = new Agent(binding, { agentId: binding.daemonBootId, name: '' });
    return collection.call(Agent.roster, {}, Agent.decodeRoster, { query: true });
  }
  static decodeRoster(value: unknown): Data & { agents: AgentSnapshot[] } {
    // The live stream has its own epoch. The transport independently fences the IPC boot.
    if (!record(value) || !text(value.daemonBootId) || !record(value.livePosition) ||
        value.livePosition.bootId !== value.daemonBootId || !Array.isArray(value.agents) ||
        !value.agents.every(row => record(row) && text(row.agentId) && typeof row.name === 'string' &&
          (row.sessionId == null || text(row.sessionId)))) throw new TypeError('Invalid roster');
    return { ...value, agents: value.agents };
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
  if (!exact(call, 'mode', 'method', 'params') || call.mode !== 'query') return false;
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
  if (!record(p) || !text(p.agentId)) return false;
  const agent = scope.lookup('Agent', p.agentId);
  if (agent?.agentId !== p.agentId || !text(agent.sessionId)) return false;
  if (target.method === Agent.stopMethod) return exact(p, 'agentId', 'sessionId') && agent.sessionId === p.sessionId;
  return target.method === Agent.prompt && exact(p, 'agentId', 'name', 'expectedSessionId', 'text', 'clientMessageId') &&
    agent.name === p.name && agent.sessionId === p.expectedSessionId && target.callId === p.clientMessageId &&
    typeof p.text === 'string' && !!p.text.trim();
}
