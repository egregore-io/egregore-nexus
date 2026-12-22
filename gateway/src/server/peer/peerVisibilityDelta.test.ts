// @vitest-environment node
import { describe, expect, it, vi } from "vitest";
vi.mock("../daemon/ipc", () => ({ callDaemonQuery: vi.fn() }));
import type { PeerAgentSnapshot } from "./protocol";
import type { PeerVisibility } from "./store";
import {
  applyVisibilityDelta, InvalidVisibility, resolveVisibilityDelta, VisibilityIsAll, type VisibilityDelta,
} from "./visibility";

function agent(agentId: string, name: string): PeerAgentSnapshot {
  return { agentId, name, harness: "codex", mode: "headless", presence: "online", active: true, startedAt: 1, updatedAt: 1 };
}
const agents = [agent("a_alice", "alice"), agent("a_bravo", "bravo"), agent("a_carol", "carol"), agent("a_twin1", "twin"), agent("a_twin2", "twin")];
const groupsWith = (known: Record<string, string[]>) => vi.fn(async (name: string) => ({
  exists: name in known, agentIds: known[name] ?? [],
}));
const delta = (add: Partial<VisibilityDelta["add"]> = {}, remove: Partial<VisibilityDelta["remove"]> = {}): VisibilityDelta => ({
  add: { agentIds: [], groups: [], ...add }, remove: { agentIds: [], literals: [], ...remove },
});
const selected = (agentIds: string[], groups: string[] = []): PeerVisibility => ({ mode: "selected", agentIds, groups });
const none: PeerVisibility = { mode: "none", agentIds: [] };
const all: PeerVisibility = { mode: "all", agentIds: [] };

describe("visibility --add/--remove selectors", () => {
  it("resolves IDs and unique names, requires added groups to exist, and keeps unknown removals literal", async () => {
    const resolver = groupsWith({ team: ["a_carol"] });
    expect(await resolveVisibilityDelta("alice, a_bravo;team", "carol|gone-group", agents, resolver)).toEqual({
      add: { agentIds: ["a_alice", "a_bravo"], groups: ["team"] },
      remove: { agentIds: ["a_carol"], literals: ["gone-group"] },
    });
    expect(resolver).toHaveBeenCalledExactlyOnceWith("team");
    expect(await resolveVisibilityDelta(undefined, "a_alice", agents, resolver)).toEqual(delta({}, { agentIds: ["a_alice"] }));
  });

  it.each([
    ["no add or remove", undefined, undefined],
    ["empty add", "", undefined],
    ["all is not a selector", "all", undefined],
    ["none is not a selector", undefined, "none"],
    ["missing added group", "no-such-group", undefined],
    ["ambiguous name", "twin", undefined],
    ["ambiguous removal", undefined, "twin"],
    ["same selector in both", "alice", "alice"],
    ["same agent by name and ID", "alice", "a_alice"],
    ["dangling delimiter", "alice,", undefined],
  ])("rejects %s", async (_label, add, remove) => {
    await expect(resolveVisibilityDelta(add, remove, agents, groupsWith({}))).rejects.toBeInstanceOf(InvalidVisibility);
  });

  it("adds to none and to a selected list, reporting what was already present", () => {
    expect(applyVisibilityDelta(none, delta({ agentIds: ["a_alice"], groups: ["team"] }), "owner")).toEqual({
      next: selected(["a_alice"], ["team"]),
      added: [{ kind: "agent", agentId: "a_alice" }, { kind: "group", group: "team" }], removed: [], unchanged: [],
    });
    const result = applyVisibilityDelta(selected(["a_alice"]), delta({ agentIds: ["a_alice", "a_bravo"] }), "owner");
    expect(result.next).toEqual(selected(["a_alice", "a_bravo"]));
    expect(result.added).toEqual([{ kind: "agent", agentId: "a_bravo" }]);
    expect(result.unchanged).toEqual([{ kind: "agent", agentId: "a_alice" }]);
  });

  it("removes agents and groups, drops to none when the list empties, and ignores absent entries", () => {
    const start = selected(["a_alice", "a_bravo"], ["team"]);
    const partial = applyVisibilityDelta(start, delta({}, { agentIds: ["a_bravo"], literals: ["team", "missing"] }), "owner");
    expect(partial.next).toEqual(selected(["a_alice"]));
    expect(partial.removed).toEqual([{ kind: "agent", agentId: "a_bravo" }, { kind: "group", group: "team" }]);
    expect(partial.unchanged).toEqual([{ kind: "selector", selector: "missing" }]);
    // A deleted agent's stored ID can still be removed literally.
    expect(applyVisibilityDelta(selected(["a_deleted"]), delta({}, { literals: ["a_deleted"] }), "owner").next).toEqual(none);
    const noop = applyVisibilityDelta(none, delta({}, { agentIds: ["a_alice"] }), "owner");
    expect(noop.next).toBe(none);
    expect(noop.removed).toEqual([]);
  });

  it("treats add under all as already visible and refuses removal from all", () => {
    const result = applyVisibilityDelta(all, delta({ agentIds: ["a_alice"] }), "owner");
    expect(result.next).toBe(all);
    expect(result.unchanged).toEqual([{ kind: "agent", agentId: "a_alice" }]);
    expect(() => applyVisibilityDelta(all, delta({}, { agentIds: ["a_alice"] }), "owner")).toThrow(VisibilityIsAll);
    expect(() => applyVisibilityDelta(all, delta({ agentIds: ["a_bravo"] }, { agentIds: ["a_alice"] }), "owner"))
      .toThrow(/Visibility for owner is 'all'; set an explicit list first \(nexus link visibility owner <list>\)/);
  });

  it("enforces the 512-selector and 32-group limits on the result", () => {
    const many = Array.from({ length: 512 }, (_, n) => `a_${n}`);
    expect(() => applyVisibilityDelta(selected(many), delta({ agentIds: ["a_extra"] }), "owner")).toThrow(InvalidVisibility);
    const groups = Array.from({ length: 32 }, (_, n) => `g${n}`);
    expect(() => applyVisibilityDelta(selected([], groups), delta({ groups: ["g32"] }), "owner")).toThrow(InvalidVisibility);
  });
});
