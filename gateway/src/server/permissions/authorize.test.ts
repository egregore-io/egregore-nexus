// @vitest-environment node
// T-1234: one permission module. Every Gateway permission decision is `authorize(principal,
// action, context)`. These pin today's route outcomes (no behaviour change) plus the system tier.
import { describe, expect, it } from "vitest";
import { Kind, Locality, Tier } from "@shared/types";
import type { GatewayCallerIdentity } from "../api/http";
import { HUMAN_ADMIN_SCOPES } from "../auth/principal";
import {
  ACTIONS, authorize, hasOperatorAuthority, isHumanOperator, isOperatorControlCaller, isPrivilegedAgent, type Action,
} from "./authorize";

const human: GatewayCallerIdentity = {
  name: "earl", project: "default", kind: Kind.Human, locality: Locality.Local, tier: Tier.Admin,
  credentialFacet: "human", scopes: [...HUMAN_ADMIN_SCOPES],
};
const remoteAdmin: GatewayCallerIdentity = { ...human, locality: Locality.External };
const agent: GatewayCallerIdentity = {
  name: "blake", project: "default", kind: Kind.Agent, locality: Locality.Local, tier: Tier.Agent,
  credentialFacet: "machine", scopes: ["message:send", "message:read", "search:read", "thread:read"],
  agentId: "a_blake", sessionId: "s_blake",
};
const system: GatewayCallerIdentity = {
  ...agent, name: "daily-reminder", kind: Kind.App, tier: Tier.System, agentId: "a_reminder",
  scopes: [...agent.scopes!, "thread:write", "agent:read", "agent:configure"],
};
const scopedAdmin: GatewayCallerIdentity = { ...human, scopes: ["agent:read"] };

describe("authorize", () => {
  it("refuses an unauthenticated caller for every protected action", () => {
    for (const action of Object.keys(ACTIONS) as Action[]) {
      expect(authorize(undefined, action).allow, action).toBe(false);
    }
  });

  it("lets the local human admin do everything", () => {
    for (const action of Object.keys(ACTIONS) as Action[]) {
      expect(authorize(human, action, { localLinkAdmin: () => true }).allow, action).toBe(true);
    }
  });

  it("keeps an agent to its own scopes and refuses every admin-tier action with the tier message", () => {
    expect(authorize(agent, "message.send").allow).toBe(true);
    expect(authorize(agent, "agent.configure")).toEqual({
      allow: false, status: 403, message: "missing required scope: agent:configure", reason: "scope",
    });
    for (const action of ["agent.admin", "agent.lifecycle", "agent.launch", "thread.write", "admin", "source.manage", "mcp.policy", "peer.link"] as Action[]) {
      expect(authorize(agent, action), action).toEqual({
        allow: false, status: 403, message: "requires admin tier", reason: "tier",
      });
    }
  });

  it("checks tier before scope, the order routes use today", () => {
    expect(authorize(scopedAdmin, "agent.read").allow).toBe(true);
    expect(authorize(scopedAdmin, "agent.lifecycle")).toMatchObject({ allow: false, reason: "scope", message: "missing required scope: agent:lifecycle" });
  });

  it("keeps MCP policy local: a remote admin is refused, an owner passkey is not", () => {
    expect(authorize(remoteAdmin, "mcp.policy")).toEqual({
      allow: false, status: 403, message: "requires a local operator", reason: "locality",
    });
    expect(authorize({ ...remoteAdmin, access: "owner", ownerSession: {} as never }, "mcp.policy").allow).toBe(true);
  });

  it("asks the request-level check for peer link administration", () => {
    expect(authorize(human, "peer.link", { localLinkAdmin: () => false })).toEqual({
      allow: false, status: 403, reason: "link-admin",
      message: "peer link administration requires a local human admin or local operator",
    });
  });

  it("gives a system identity the user's reach (list A) and never an admin action", () => {
    for (const action of ["message.send", "message.read", "thread.write", "agent.read", "agent.configure"] as Action[]) {
      expect(authorize(system, action).allow, action).toBe(true);
    }
    for (const action of ["agent.admin", "agent.lifecycle", "agent.launch", "admin", "source.manage", "mcp.policy", "peer.link"] as Action[]) {
      expect(authorize(system, action, { localLinkAdmin: () => true }).allow, action).toBe(false);
    }
  });
});

describe("T-1296: operator authority", () => {
  const privileged: GatewayCallerIdentity = {
    ...agent, name: "trisha", tier: Tier.Admin, agentId: "a_trisha", sessionId: "s_trisha", tokenId: "tok_trisha",
  };
  const operator: GatewayCallerIdentity = { ...human, sessionId: "local-operator" };

  it("admits the human operator and a privileged agent, and nothing else", () => {
    expect(hasOperatorAuthority(operator)).toBe(true);
    expect(isPrivilegedAgent(privileged)).toBe(true);
    expect(hasOperatorAuthority(privileged)).toBe(true);
    expect(isOperatorControlCaller(privileged)).toBe(true);
    for (const caller of [
      agent,
      system,
      { ...privileged, locality: undefined },
      { ...privileged, locality: Locality.External },
      { ...privileged, locality: Locality.Trusted },
      { ...privileged, kind: undefined },
      { ...privileged, kind: Kind.App },
      { ...privileged, agentId: undefined },
      { ...privileged, tokenId: undefined },
      { ...privileged, access: "peer" },
      { ...privileged, access: "guest" },
      { ...privileged, devicePrincipal: { deviceId: "dev" } as never },
      { ...privileged, ownerSession: { sessionId: "own" } as never },
    ] as GatewayCallerIdentity[]) {
      expect(hasOperatorAuthority(caller), JSON.stringify(caller)).toBe(false);
      expect(isOperatorControlCaller(caller), JSON.stringify(caller)).toBe(false);
    }
  });

  it("keeps the exclusions on the human-only predicate", () => {
    expect(isHumanOperator(privileged)).toBe(false);
    expect(isHumanOperator(operator)).toBe(true);
  });
});
