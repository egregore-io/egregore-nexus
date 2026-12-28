import type { Client } from "@libsql/client";
import { parseSessionAcpState, projectSessionModels } from "../acp/session";
import { deriveSocketRequest } from "../auth/requestIdentity";
import { canonicalAgentSessionTarget, canonicalSessionModelReport } from "../read/canonical";
import { gatewayNowStore, type GatewayNowStore } from "../now/index";
import {
  gatewayPushEvents,
  sessionModelContentFingerprint,
  type GatewayPushEvents,
  type SessionModelFrame,
} from "./pushEventsBus.mjs";

export interface SessionModelSourceSubscription {
  ready: Promise<void>;
  close(): void;
}

export interface SessionModelSource {
  subscribeSession(
    request: Request,
    binding: { agentId: string; sessionId: string; runtimeId?: string | null },
    onFrame: (frame: SessionModelFrame) => boolean | void,
  ): SessionModelSourceSubscription;
  close(): void;
}

export function buildSessionModelFrame(input: {
  agentId: string;
  sessionId: string;
  runtimeId?: string | null;
  projected: Record<string, unknown>;
  ts?: string;
}): SessionModelFrame {
  const projected = input.projected;
  const binding =
    projected.binding && typeof projected.binding === "object" && !Array.isArray(projected.binding)
      ? (projected.binding as Record<string, unknown>)
      : undefined;
  const runtimeId =
    typeof binding?.runtimeId === "string" && binding.runtimeId
      ? binding.runtimeId
      : input.runtimeId ?? null;
  return {
    ...(projected as Record<string, unknown>),
    t: "session.model",
    agentId: input.agentId,
    sessionId: input.sessionId,
    runtimeId,
    ts: input.ts ?? new Date().toISOString(),
  };
}

export function createSessionModelSource(options: {
  fetchHandler(request: Request): Promise<Response>;
  pushEvents?: GatewayPushEvents;
}): SessionModelSource {
  const pushEvents = options.pushEvents ?? gatewayPushEvents;
  const subscriptions = new Set<SessionModelSourceSubscription>();
  let closed = false;

  return {
    subscribeSession(request, binding, onFrame) {
      if (closed) {
        return { ready: Promise.resolve(), close() {} };
      }
      let stopped = false;
      let reading = false;
      let rerun = false;
      let lastFp = "";
      let resolveReady!: () => void;
      const ready = new Promise<void>((done) => {
        resolveReady = done;
      });
      const currentAbort = new AbortController();

      const emitIfChanged = (frame: SessionModelFrame, publishToBus = false) => {
        if (stopped || closed) return;
        const fp = sessionModelContentFingerprint(frame);
        if (!fp || fp === lastFp) return;
        lastFp = fp;
        if (publishToBus) {
          pushEvents.publishSessionModel(frame);
        }
        try {
          if (onFrame(frame) === false) sub.close();
        } catch {
          sub.close();
        }
      };

      const fetchInitialOrRefresh = async (publishToBus = false) => {
        if (stopped || closed) return;
        if (reading) {
          rerun = true;
          return;
        }
        reading = true;
        try {
          const url = new URL(
            `/api/v1/sessions/${encodeURIComponent(binding.sessionId)}/models`,
            request.url,
          );
          url.searchParams.set("agentId", binding.agentId);
          const response = await options.fetchHandler(
            deriveSocketRequest(request, url, {
              method: "GET",
              headers: request.headers,
              signal: currentAbort.signal,
            }),
          );
          if (stopped || closed || !response.ok) return;
          const projected = (await response.json()) as Record<string, unknown>;
          if (!projected || typeof projected !== "object" || Array.isArray(projected)) return;
          if (typeof projected.availability !== "string") return;
          emitIfChanged(
            buildSessionModelFrame({
              agentId: binding.agentId,
              sessionId: binding.sessionId,
              runtimeId: binding.runtimeId ?? response.headers.get("x-nexus-runtime-id"),
              projected,
            }),
            publishToBus,
          );
        } catch {
          // Best-effort read; live pushes remain active.
        } finally {
          reading = false;
          resolveReady();
          if (rerun && !stopped && !closed) {
            rerun = false;
            void fetchInitialOrRefresh(true);
          }
        }
      };

      const offModel = pushEvents.subscribeSessionModel((frame) => {
        if (frame.agentId !== binding.agentId || frame.sessionId !== binding.sessionId) return;
        emitIfChanged(frame, false);
      });

      const offInv = pushEvents.subscribeSessionModelInvalidations((inv) => {
        const matchAgent = !inv.agentId || inv.agentId === binding.agentId;
        const matchSession = !inv.sessionId || inv.sessionId === binding.sessionId;
        if (matchAgent && matchSession) {
          void fetchInitialOrRefresh(true);
        }
      });

      const sub: SessionModelSourceSubscription = {
        ready,
        close() {
          if (stopped) return;
          stopped = true;
          currentAbort.abort();
          offModel();
          offInv();
          subscriptions.delete(sub);
          resolveReady();
        },
      };
      subscriptions.add(sub);
      void fetchInitialOrRefresh();
      return sub;
    },
    close() {
      if (closed) return;
      closed = true;
      for (const sub of [...subscriptions]) sub.close();
      subscriptions.clear();
    },
  };
}

export async function projectAndPublishSessionModelFromAcpState(input: {
  canonicalDb?: () => Client | Promise<Client>;
  sessionId: string;
  agentId?: string;
  rawState: unknown;
  pushEvents?: GatewayPushEvents;
  nowStore?: GatewayNowStore;
}): Promise<boolean> {
  const pushEvents = input.pushEvents ?? gatewayPushEvents;
  const nowStore = input.nowStore ?? gatewayNowStore;
  if (!input.rawState || typeof input.rawState !== "object" || Array.isArray(input.rawState)) {
    return false;
  }
  const raw = input.rawState as Record<string, unknown>;
  const rawBinding =
    raw.binding && typeof raw.binding === "object" && !Array.isArray(raw.binding)
      ? (raw.binding as Record<string, unknown>)
      : undefined;

  let agentId =
    (typeof input.agentId === "string" && input.agentId.trim()) ||
    (typeof rawBinding?.agentId === "string" && rawBinding.agentId.trim()) ||
    pushEvents.resolveAgentId({ sessionId: input.sessionId }) ||
    undefined;
  let runtimeId =
    (typeof rawBinding?.runtimeId === "string" && rawBinding.runtimeId.trim()) || undefined;
  let db: Client | undefined;

  if (nowStore?.hydrated) {
    const ramTarget = nowStore.getAgentSessionTarget({
      sessionId: input.sessionId,
      ...(agentId ? { agentId, exact: true } : {}),
    });
    if (ramTarget?.owner?.agentId) {
      agentId ??= ramTarget.owner.agentId;
      runtimeId ??= ramTarget.runtimeId ?? input.sessionId;
    }
  } else if (input.canonicalDb) {
    try {
      db = await input.canonicalDb();
      const target = await canonicalAgentSessionTarget(db, {
        sessionId: input.sessionId,
        ...(agentId ? { agentId, exact: true } : {}),
      }).catch(() => undefined);
      if (target?.owner?.agentId) {
        agentId ??= target.owner.agentId;
        runtimeId ??= target.runtimeId ?? input.sessionId;
      }
    } catch {
      db = undefined;
    }
  }

  if (!agentId) return false;
  const resolvedRuntimeId = runtimeId ?? input.sessionId;
  const candidate = {
    version: 1,
    ...raw,
    binding: {
      agentId,
      runtimeId: resolvedRuntimeId,
      sessionId: input.sessionId,
    },
  };

  let parsed;
  try {
    parsed = parseSessionAcpState(candidate, { agentId, sessionId: input.sessionId });
  } catch {
    return false;
  }

  let storedReport;
  if (parsed.backend === "headed") {
    if (nowStore?.hydrated) {
      storedReport = nowStore.getSessionModelReport(parsed.binding);
    } else if (db) {
      storedReport = await canonicalSessionModelReport(db, parsed.binding).catch(() => undefined);
    }
  }
  const projected = projectSessionModels(parsed, storedReport);
  return pushEvents.publishSessionModel(
    buildSessionModelFrame({
      agentId,
      sessionId: input.sessionId,
      runtimeId: parsed.binding.runtimeId,
      projected,
    }),
  );
}
