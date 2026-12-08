// Agent session route — `/agent/$handle` where `handle` is `<name>:<session_id>`.
//
// This is the OPERATOR's view onto one daemon-owned harness session (NOT a "DM" —
// a DM is agent↔agent). Whatever the operator types here injects a turn into that
// session; the harness's reply AND the operator's own input stream back as the
// session's AG-UI `observe` feed. The `nexus attach <name>` TUI is the terminal
// twin of this view — both watch the same session, so they mirror each other.
//
// The `session_id` in the handle disambiguates the exact session (names are
// roster-unique today, but the id is explicit so the view can never address the
// wrong session). Addressing the observe/prompt by name stays correct because the
// name resolves to this one session.
//
// Lane B: observes `/api/agui/observe?session=<name>` (agent.update stream).
// Composer: session input (`POST /api/conversation/prompt`) — NOT a bus send.
import { useState } from "react";
import { createFileRoute } from "@tanstack/react-router";
import { hasDeviceScope } from "@app/deviceAuth";
import { gatewayFetch } from "@app/gatewayClient";
import { useCurrentIdentity, useIdentityName } from "@app/identity";

import {
  AgentContext,
  ConversationPane,
  useAgentFacts,
  useAgentSession,
  useAgentSessionView,
} from "@modules/pane";
import { ContextPanelContent } from "@modules/shell";
import { cn } from "@shared/ui";

export const Route = createFileRoute("/agent/$handle")({ component: AgentSessionRoute });

/** Split `<name>:<session_id>` → `{ name, sessionId }`. A bare `name` (no colon) is tolerated. */
export function parseHandle(handle: string): { name: string; sessionId: string } {
  const i = handle.indexOf(":");
  if (i === -1) return { name: handle, sessionId: "" };
  return { name: handle.slice(0, i), sessionId: handle.slice(i + 1) };
}

function AgentSessionRoute() {
  const { handle } = Route.useParams();
  const { name, sessionId } = parseHandle(handle);
  const header = useAgentSessionView(name, sessionId || undefined);
  const { facts } = useAgentFacts(name);
  const identity = useCurrentIdentity().data;
  const operator = useIdentityName();
  const [interruptPending, setInterruptPending] = useState(false);
  const [interruptError, setInterruptError] = useState<string | null>(null);

  const you = operator
    ? { who: operator, glyph: operator.charAt(0).toUpperCase() }
    : undefined;

  const isDevice = Boolean(identity?.devicePrincipal);
  const canMessage = hasDeviceScope(identity, "message");
  const canOperate = hasDeviceScope(identity, "operate");
  const composerDisabledReason =
    header.composerDisabledReason ??
    (isDevice && !canMessage
      ? "Read-only device — enable Message scope on the host to send messages."
      : undefined);
  const operateDisabledReason =
    isDevice && !canOperate
      ? "Enable Operate scope on the host to control sessions."
      : undefined;

  const { messages, send, modelStatus } = useAgentSession({
    name,
    sessionId: sessionId || undefined,
    agentId: header.agentId,
    // Remote (`name@node`) sessions carry their node explicitly on observe and prompt.
    node: header.remoteNode,
    agent: {
      who: name,
      glyph: name.charAt(0).toUpperCase(),
      presence: header.presence,
    },
    you,
  });

  async function handleInterrupt() {
    if (!sessionId || !header.agentId || operateDisabledReason || interruptPending) return;
    setInterruptPending(true);
    setInterruptError(null);
    try {
      const res = await gatewayFetch("/api/conversation/interrupt", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          name,
          agentId: header.agentId,
          expectedSessionId: sessionId,
          ...(header.remoteNode ? { node: header.remoteNode } : {}),
        }),
      });
      if (!res.ok) {
        const body = (await res.json().catch(() => null)) as { error?: string } | null;
        setInterruptError(body?.error ?? `Stop failed (HTTP ${res.status})`);
      }
    } catch {
      setInterruptError("Network error while stopping session.");
    } finally {
      setInterruptPending(false);
    }
  }

  return (
    <>
      <ConversationPane
        view={{
          key: name,
          title: header.title,
          presence: header.presence,
          topic: header.topic,
          remoteNode: header.remoteNode,
          composerDisabledReason,
          composerPlaceholder: header.composerPlaceholder,
          composerLabel: header.composerLabel,
        }}
        items={messages}
        onSend={send}
        composerStatus={interruptError ?? modelStatus}
        textRenderer="streamdown"
        actions={
          <div className="flex items-center gap-2">
            {operateDisabledReason && (
              <span className="text-[11px] text-text-faint">
                {operateDisabledReason}
              </span>
            )}
            <button
              type="button"
              disabled={Boolean(operateDisabledReason) || !sessionId || !header.agentId || interruptPending}
              title={operateDisabledReason ?? "Interrupt active turn"}
              onClick={() => { void handleInterrupt(); }}
              className={cn(
                "rounded-pill border border-border-subtle bg-[color:var(--lens-fill-active)] px-3 py-1 text-[12px] font-semibold text-text-normal outline-none transition-colors",
                "hover:border-[color:var(--lens-focus-halo)] hover:bg-bg-hover focus-visible:ring-2 focus-visible:ring-white/20 disabled:cursor-not-allowed disabled:opacity-50",
              )}
            >
              {interruptPending ? "Stopping…" : "Stop"}
            </button>
          </div>
        }
      />
      <ContextPanelContent>
        <AgentContext
          facts={facts}
          session={sessionId || undefined}
          permissionNotice={isDevice ? "Permission approvals require local host access." : undefined}
          operateNotice={operateDisabledReason}
        />
      </ContextPanelContent>
    </>
  );
}
