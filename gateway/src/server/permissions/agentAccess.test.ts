// T-1234 2(b): the Gateway's evaluator runs the shared agent-access case table; the daemon's
// evaluator (nexus-identity tests/agent_access_cases.rs) runs the same table.
import { describe, expect, it } from "vitest";
import table from "./agentAccessCases.json";
import { decideAgentAccess, type AgentAccessGrant, type AgentAccessMode } from "./agentAccess";

type Case = (typeof table.cases)[number] & { caller?: object; target?: object; grants?: AgentAccessGrant[]; grantIndex?: number };

describe("T-1234: the shared agent-access rule", () => {
  it("covers the case table", () => expect(table.cases.length).toBeGreaterThanOrEqual(30));
  it.each((table.cases as Case[]).map(c => [c.name, c] as const))("%s", (_name, c) => {
    const caller = { ...table.defaults.caller, ...(c.caller ?? {}) };
    const target = { ...table.defaults.target, ...(c.target ?? {}) };
    const decision = decideAgentAccess(caller as never, target as never, c.grants ?? [], c.mode as AgentAccessMode);
    expect(decision.via).toBe(c.expect);
    if (c.expect === "grant") expect(decision).toMatchObject({ grantIndex: c.grantIndex ?? 0 });
  });
});
