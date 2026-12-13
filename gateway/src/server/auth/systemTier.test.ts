// @vitest-environment node
// T-898 system tier (Owner 12-10, list A): a system identity (an SDK script) gets the user's reach
// without admin commands. It controls and observes unprotected agents, sees every thread, and
// manages threads; it never sees other agents' DMs and never passes an admin gate.
import { describe, expect, it } from "vitest";
import { Kind, Tier } from "@shared/types";
import type { GatewayCallerIdentity } from "../api/http";
import type { AgentOwnerRow } from "../read/queries";
import { canAccessAcpTarget } from "../acp/authority";
import { createGatewayNowStore } from "../now/nowStore.mjs";
import { principalMeetsTier } from "./principal";
import { authorize } from "../permissions/authorize";

const system: GatewayCallerIdentity = {
  name: "daily-reminder",
  project: "default",
  kind: Kind.App,
  tier: Tier.System,
  agentId: "a_reminder",
  sessionId: "s_reminder",
  // What requestIdentity grants a local-IPC system caller.
  scopes: ["message:send", "message:read", "search:read", "thread:read", "thread:write", "agent:read", "agent:configure"],
};
const agent: GatewayCallerIdentity = { ...system, name: "plain", tier: Tier.Agent, kind: Kind.Agent, agentId: "a_plain", sessionId: "s_plain", scopes: ["message:send", "message:read", "search:read", "thread:read"] };
const worker: AgentOwnerRow = { agentId: "a_worker", name: "worker", tier: "agent", sessionKind: "agent", sessionTier: "agent" };
const protectedLead: AgentOwnerRow = { agentId: "a_lead", name: "lead", tier: "admin", sessionKind: "agent", sessionTier: "admin" };

describe("system tier", () => {
  it("controls unprotected agents through ACP without a grant, never protected ones", () => {
    expect(canAccessAcpTarget(worker, system, [], "default")).toBe(true);
    expect(canAccessAcpTarget(protectedLead, system, [], "default")).toBe(false);
    expect(canAccessAcpTarget(worker, agent, [], "default")).toBe(false);
  });

  it("never passes an admin tier gate, but passes a route open to the user's reach", () => {
    expect(principalMeetsTier(system, Tier.Admin)).toBe(false);
    expect(authorize(system, "thread.write").allow).toBe(true);
    expect(authorize(system, "admin").allow).toBe(false);
    expect(authorize(agent, "thread.write").allow).toBe(false);
  });

  it("observes every thread head but never other agents' DMs", () => {
    const store = createGatewayNowStore({ gatewayBootId: "gw-system-tier" });
    store.setThreadMembers("lane", ["someone-else"]);
    const threadHead = { scope: "thread", threadName: "lane" };
    expect(store.canObserveThreadHeadSync(system, threadHead)).toBe(true);
    expect(store.canObserveThreadHeadSync(agent, threadHead)).toBe(false);
    const otherDm = { scope: "dm", from: "alice", toName: "bravo", fromAgentId: "a_alice", toAgentId: "a_bravo" };
    expect(store.canObserveThreadHeadSync(system, otherDm)).toBe(false);
    const ownDm = { scope: "dm", from: "daily-reminder", toName: "bravo", fromAgentId: "a_reminder", toAgentId: "a_bravo" };
    expect(store.canObserveThreadHeadSync(system, ownDm)).toBe(true);
  });
});
