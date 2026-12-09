import type { RuntimeModelReport } from "@shared/types";
import type { GatewayCallerIdentity } from "../api/http";
import type { GatewayPushEvents } from "../agui/pushEventsBus.mjs";
import type { ProjectedRemoteAgentRow } from "../peer/store";
import type { CanonicalAgentSessionLookup, CanonicalAgentSessionTarget } from "../read/canonical";
import type { AgentAccessGrantRow, AgentOwnerRow, AgentRuntimeRow, AgentShowRow, MemberRow } from "../read/queries";

export interface DevicePrincipalLike {
  deviceId?: string;
  sessionId?: string;
  scopes?: ReadonlySet<string> | readonly string[];
  resources?: {
    agentIds?: readonly string[];
    denyAgentIds?: readonly string[];
    threadIds?: readonly string[];
    denyThreadIds?: readonly string[];
    projectIds?: readonly string[];
  };
}

export type NowStoreCaller = GatewayCallerIdentity & {
  devicePrincipal?: DevicePrincipalLike;
};

export type NowTopic =
  | "now.agent.status"
  | "now.session.turn"
  | "now.agent.lifecycle"
  | "now.session.model"
  | "now.thread.head"
  | "now.session.transcript_head";

export interface NowRingDelta {
  liveSeq: number;
  topic: NowTopic;
  entityKey: string;
  ts: number;
  data: Record<string, unknown>;
  byteSize: number;
}

export type NowSubscriptionResolution =
  | {
      kind: "gap";
      reason: "epoch_changed" | "ahead_of_head" | "ring_evicted";
      streamEpoch: string;
      afterSeq: number;
      currentSeq: number;
      snapshotItems: Array<Record<string, unknown>>;
    }
  | {
      kind: "snapshot";
      resumed: false;
      streamEpoch: string;
      afterSeq: number;
      currentSeq: number;
      snapshotItems: Array<Record<string, unknown>>;
    }
  | {
      kind: "deltas";
      resumed: true;
      streamEpoch: string;
      afterSeq: number;
      currentSeq: number;
      deltas: NowRingDelta[];
    };

export interface GatewayNowStore {
  readonly gatewayBootId: string;
  readonly daemonBootId: string | null;
  readonly hydrated: boolean;
  readonly bootstrapping: boolean;
  readonly liveSeq: number;
  readonly ringFloorSeq: number;
  readonly authRevision: number;
  markHydrated(value?: boolean): void;
  setBootstrapping(value?: boolean): void;
  waitUntilHydrated(timeoutMs?: number): Promise<boolean>;
  bumpAuthRevision(reason?: string): void;
  upsertIdentity(payload: unknown, occurredAt?: number, emitDelta?: boolean): unknown;
  upsertRuntime(payload: unknown, occurredAt?: number, emitDelta?: boolean): { applied: boolean; runtime?: unknown };
  stopRuntime(payload: unknown, occurredAt?: number, emitDelta?: boolean): unknown;
  updatePresence(payload: unknown, occurredAt?: number, emitDelta?: boolean): unknown;
  updateSupervisionReport(payload: unknown, occurredAt?: number, emitDelta?: boolean): boolean;
  updateRuntimeSubagents(payload: unknown, occurredAt?: number, emitDelta?: boolean): boolean;
  removeIdentity(agentId: string, occurredAt?: number, emitDelta?: boolean): boolean;
  updateIdentityMetadata(agentId: string, metadata: unknown, revision?: number, occurredAt?: number, emitDelta?: boolean): boolean;
  applyBootstrapSnapshot(snapshot: unknown): { epochChanged: boolean; stoppedRuntimeIds?: string[] };
  applyClassAProjectionEvent(event: { kind: string; daemonEpoch?: string; occurredAt?: number; payload?: unknown }, context?: { epochChanged?: boolean }): boolean;
  recordAgentLifecycle(frame: unknown): NowRingDelta | undefined;
  recordTranscriptHead(frame: unknown): NowRingDelta | undefined;
  recordSessionModel(frame: unknown): NowRingDelta | undefined;
  recordTurnObservation(payload: unknown): NowRingDelta | undefined;
  recordThreadHeadFromMessage(payload: unknown, occurredAt?: number): NowRingDelta | undefined;
  recordRawLiveSignal(frame: unknown, occurredAt?: number): boolean;
  setThreadMembers(threadKey: string, memberKeys: Iterable<string>): void;
  setThreadAlias?(threadName: string, threadId: string): void;
  syncRemoteAgents(rows: ProjectedRemoteAgentRow[]): void;
  getMembers(opts?: { includeOffline?: boolean; project?: string; subagentsByRuntimeId?: Record<string, unknown[]> }): MemberRow[];
  getMemberByTarget(opts?: { agentId?: string; sessionId?: string; includeOffline?: boolean; subagentsByRuntimeId?: Record<string, unknown[]> }): MemberRow | undefined;
  getRuntimes(opts?: { includeStopped?: boolean; project?: string; subagentsByRuntimeId?: Record<string, unknown[]> }): AgentRuntimeRow[];
  getAgentRuntimesFor(id: string, opts?: { includeStopped?: boolean; project?: string; subagentsByRuntimeId?: Record<string, unknown[]> }): { agentId: string; runtimes: AgentRuntimeRow[] } | undefined;
  getAgentShow(id: string, opts?: { includeStopped?: boolean; project?: string; subagentsByRuntimeId?: Record<string, unknown[]> }): AgentShowRow | undefined;
  getAgentSessionTarget(lookup: string | CanonicalAgentSessionLookup): CanonicalAgentSessionTarget | undefined;
  getAccessGrantsByAgentId(agentId: string): AgentAccessGrantRow[];
  getSessionModelReport(binding: { agentId: string; runtimeId: string; sessionId: string }): { report?: RuntimeModelReport; reason?: string } | undefined;
  canObserveSync(caller: NowStoreCaller | undefined, target?: { agentId?: string; sessionId?: string }): boolean;
  canObserveThreadHeadSync(caller: NowStoreCaller | undefined, head: Record<string, unknown>): boolean;
  canObserveTopicPayloadSync(caller: NowStoreCaller | undefined, topic: string, payload: Record<string, unknown>): boolean;
  resolveSubscription(topic: string, streamEpoch: string | null | undefined, afterSeq: number, caller: NowStoreCaller | undefined): NowSubscriptionResolution;
  subscribeDeltas(listener: (delta: NowRingDelta) => void): () => void;
  subscribeAuthInvalidations(listener: (info: { authRevision: number; reason: string }) => void): () => void;
  attachPushEvents(pushEvents: GatewayPushEvents): () => void;
  topicHeadSeq(topic: string): number;
  stats(): {
    gatewayBootId: string;
    daemonBootId: string | null;
    hydrated: boolean;
    bootstrapping: boolean;
    liveSeq: number;
    ringFloorSeq: number;
    ringSize: number;
    ringBytes: number;
    maxRingDeltas: number;
    maxRingBytes: number;
    authRevision: number;
    identityCount: number;
    runtimeCount: number;
    remoteCount: number;
    topicHeads: Record<string, number>;
  };
  reset(): void;
}

export declare const NOW_TOPICS: readonly NowTopic[];
export declare const CLASS_A_PROJECTION_KINDS: ReadonlySet<string>;
export declare const CLASS_B_PROJECTION_KINDS: ReadonlySet<string>;
export declare function isNowTopic(topic: unknown): topic is NowTopic;
export declare function isClassAProjectionKind(kind: unknown): boolean;
export declare function isClassBProjectionKind(kind: unknown): boolean;
export declare function hasDeviceReadScope(dp: DevicePrincipalLike | undefined): boolean;
export declare function isDeviceResourceAllowedSync(
  dp: DevicePrincipalLike | undefined,
  kind: "agent" | "thread" | "project",
  id: string,
): boolean;
export declare function canObserveOwnerSync(
  owner: AgentOwnerRow | undefined,
  caller: NowStoreCaller | undefined,
  permittedGrants?: AgentAccessGrantRow[],
): boolean;
export declare function createGatewayNowStore(options?: {
  gatewayBootId?: string;
  maxRingDeltas?: number;
  maxRingBytes?: number;
  now?: () => number;
}): GatewayNowStore;
export declare const gatewayNowStore: GatewayNowStore;

export type DurableEventCommittedListener = (committed: {
  seq: number;
  durableEpoch: string;
  eventId: string;
  daemonEpoch: string;
  daemonSeq: number;
  topic: string;
  kind: string;
  occurredAt: number;
  payload: unknown;
}) => void;

export declare function subscribeDurableEventsCommitted(
  listener: DurableEventCommittedListener,
): () => void;

export declare function notifyDurableEventCommitted(
  committed: Parameters<DurableEventCommittedListener>[0],
): void;
