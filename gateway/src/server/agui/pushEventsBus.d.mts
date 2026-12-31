export type AgentLifecycleAction = "start" | "stop" | "restart" | "kill" | "evict" | "delete";
export type AgentLifecyclePhase =
  | "queued"
  | "starting"
  | "spawning"
  | "ready"
  | "stopping"
  | "stopped"
  | "completed"
  | "failed";

export interface AgentLifecycleIncarnation {
  id: string;
  startedAt: number;
}

export interface AgentLifecycleFrame {
  t: "agent.lifecycle";
  commandId: string | null;
  agentId: string;
  sessionId: string | null;
  action: AgentLifecycleAction;
  phase: AgentLifecyclePhase;
  revision: number;
  detail: string | null;
  error: string | null;
  incarnation: AgentLifecycleIncarnation | null;
  incarnationRevision: number | null;
  member?: Record<string, unknown> | null;
  ts: string;
}

export interface SessionTranscriptUpdatedFrame {
  t: "session.transcript.updated";
  agentId: string;
  sessionId: string;
  latestSeq: number;
  ts: string;
}

export interface SessionModelFrame {
  t: "session.model";
  agentId: string;
  sessionId: string;
  runtimeId: string | null;
  [key: string]: unknown;
  ts: string;
}

export interface DaemonSessionModelStatePayload {
  sessionId: string;
  agentId?: string;
  state: unknown;
}

export interface GatewayPushEvents {
  rememberLifecycleCommand(input: {
    commandId: string;
    agentId?: string | null;
    sessionId?: string | null;
    name?: string | null;
    action: AgentLifecycleAction;
  }): void;
  resolveAgentId(lookup: { agentId?: string; sessionId?: string; name?: string }): string | undefined;
  activeLifecycleCommandFor(agentId: string): {
    commandId: string;
    agentId: string | null;
    sessionId: string | null;
    name: string | null;
    action: AgentLifecycleAction;
  } | undefined;
  emitAgentLifecycle(input: {
    commandId?: string | null;
    agentId: string;
    sessionId?: string | null;
    action?: AgentLifecycleAction;
    phase: AgentLifecyclePhase;
    detail?: string | null;
    error?: string | null;
    incarnation?: AgentLifecycleIncarnation | null;
    incarnationRevision?: number | null;
    member?: Record<string, unknown> | null;
    ts?: string;
  }): AgentLifecycleFrame | undefined;
  latestLifecycleSeq(): number;
  replayAgentLifecycleSince(afterSeq: number): Array<Record<string, unknown>>;
  subscribeAgentLifecycle(
    listener: (frame: AgentLifecycleFrame, envelope: Record<string, unknown>) => void,
  ): () => void;
  publishTranscriptUpdated(input: { agentId: string; sessionId: string; seq?: number }): void;
  latestTranscriptState(sessionId: string): SessionTranscriptUpdatedFrame | undefined;
  subscribeTranscriptUpdated(listener: (frame: SessionTranscriptUpdatedFrame) => void): () => void;
  publishSessionModel(frame: Record<string, unknown>): boolean;
  subscribeSessionModel(listener: (frame: SessionModelFrame, fingerprint: string) => void): () => void;
  invalidateSessionModel(input: {
    agentId?: string | null;
    sessionId?: string | null;
    runtimeId?: string | null;
  }): void;
  subscribeSessionModelInvalidations(
    listener: (input: { agentId: string | null; sessionId: string | null; runtimeId: string | null }) => void,
  ): () => void;
  registerDaemonModelStateHandler(
    handler: (payload: DaemonSessionModelStatePayload) => void | Promise<void>,
  ): () => void;
  notifyDaemonModelState(payload: DaemonSessionModelStatePayload): void;
  registerMcpHubChangedHandler(
    handler: (payload: {
      scope: string;
      revision?: number;
      agentId?: string;
      op: string;
    }) => void | Promise<void>,
  ): () => void;
  notifyMcpHubChanged(payload: {
    scope: string;
    revision?: number;
    agentId?: string;
    op: string;
  }): void;
  registerPluginChangedHandler(
    handler: (payload: { plugin: string; active: boolean }) => void | Promise<void>,
  ): () => void;
  notifyPluginChanged(payload: { plugin: string; active: boolean }): void;
  registerLogSettingsChangedHandler(
    handler: (payload: { mode: "errors" | "everything"; source: string; channel: string }) => void | Promise<void>,
  ): () => void;
  notifyLogSettingsChanged(payload: {
    mode: "errors" | "everything";
    source: string;
    channel: string;
  }): void;
}

export function canonicalJsonFingerprint(value: unknown): string;
export function sessionModelContentFingerprint(frame: unknown): string;
export function normalizeLifecycleIncarnation(incarnation: unknown): AgentLifecycleIncarnation | null;
export function createGatewayPushEvents(): GatewayPushEvents;
export const gatewayPushEvents: GatewayPushEvents;
