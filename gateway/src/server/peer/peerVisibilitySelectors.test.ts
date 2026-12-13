// @vitest-environment node
import { beforeEach, describe, expect, it, vi } from "vitest";
vi.mock("../daemon/ipc", async (importActual) => ({
  GATEWAY_SERVICE_IPC_CALLER: (await importActual<typeof import("../daemon/ipc")>()).GATEWAY_SERVICE_IPC_CALLER,
  callDaemonQuery: vi.fn(),
}));
import { callDaemonQuery } from "../daemon/ipc";
import type { PeerAgentSnapshot } from "./protocol";
import {
  filterVisiblePeerAgents, InvalidVisibility, resolvePeerVisibilityGroup, resolveVisibilitySelection,
} from "./visibility";

function agent(agentId: string, name: string): PeerAgentSnapshot {
  return { agentId, name, harness: "codex", mode: "headless", presence: "online", active: true, startedAt: 1, updatedAt: 1 };
}
const agents = [agent("agent-a", "alice"), agent("opaque-id-b", "bravo"), agent("11111111-1111-4111-8111-111111111111", "carol")];
const absent = () => vi.fn(async (_name: string) => ({ exists: false, agentIds: [] as string[] }));

function deferred() {
  let resolve!: () => void;
  const promise = new Promise<void>(done => { resolve = done; });
  return { promise, resolve };
}
async function microtasks() { for (let n = 0; n < 8; n += 1) await Promise.resolve(); }

beforeEach(() => { vi.resetAllMocks(); });

describe("local peer visibility selectors", () => {
  it("defaults to all, accepts literal all/none, and copies the all roster without querying groups", async () => {
    const resolver = absent();
    for (const raw of [undefined, "all", " all "]) {
      const visibility = await resolveVisibilitySelection(raw, agents, resolver);
      expect(visibility).toEqual({ mode: "all", agentIds: [] });
      const projected = await filterVisiblePeerAgents(visibility, agents, resolver);
      expect(projected).toEqual(agents);
      expect(projected).not.toBe(agents);
    }
    const none = await resolveVisibilitySelection("none", agents, resolver);
    expect(none).toEqual({ mode: "none", agentIds: [] });
    expect(await filterVisiblePeerAgents(none, agents, resolver)).toEqual([]);
    expect(resolver).not.toHaveBeenCalled();
  });

  it("resolves exact local names and opaque immutable IDs across supported delimiters", async () => {
    const resolver = absent();
    const selected = await resolveVisibilitySelection("alice, opaque-id-b;carol | alice", agents, resolver);
    expect(selected).toEqual({ mode: "selected", agentIds: agents.map(a => a.agentId).sort(), groups: [] });
    expect(Object.isFrozen(selected.agentIds)).toBe(true);
    expect(resolver).not.toHaveBeenCalled();
    const longId = "x".repeat(256);
    expect((await resolveVisibilitySelection("short-name", [agent(longId, "short-name")], resolver)).agentIds).toEqual([longId]);
  });

  it("prefers immutable ID then exact name before any existing group and refuses ambiguous names", async () => {
    const resolver = vi.fn(async () => ({ exists: true, agentIds: ["unrelated"] }));
    const colliding = [agent("alice", "id-wins"), agent("other", "alice")];
    expect(await resolveVisibilitySelection("alice", colliding, resolver)).toEqual({ mode: "selected", agentIds: ["alice"], groups: [] });
    expect(await resolveVisibilitySelection("bravo", agents, resolver)).toEqual({ mode: "selected", agentIds: ["opaque-id-b"], groups: [] });
    await expect(resolveVisibilitySelection("duplicate", [agent("first", "duplicate"), agent("second", "duplicate")], resolver)).rejects.toBeInstanceOf(InvalidVisibility);
    expect(resolver).not.toHaveBeenCalled();
  });

  it("preserves selected identity across rename and never selects a replacement reusing its old name", async () => {
    const selected = await resolveVisibilitySelection("alice", agents, absent());
    const current = [agent("agent-a", "renamed"), agent("new-id", "alice")];
    expect(await filterVisiblePeerAgents(selected, current, absent())).toEqual([current[0]]);
    expect(await filterVisiblePeerAgents(selected, [current[1]!], absent())).toEqual([]);
  });

  it("stores existing group names, including empty old groups, and resolves membership afresh at export", async () => {
    const resolver = vi.fn(async (name: string) => ({ exists: name === "team" || name === "old-empty", agentIds: name === "team" ? ["agent-a", "remote-id"] : [] }));
    const selected = await resolveVisibilitySelection("team, old-empty, bravo", agents, resolver);
    expect(selected).toEqual({ mode: "selected", agentIds: ["opaque-id-b"], groups: ["old-empty", "team"] });
    expect(selected.agentIds).not.toContain("agent-a");
    resolver.mockImplementation(async name => ({ exists: name === "team", agentIds: [agents[2]!.agentId, "unowned-id"] }));
    expect(await filterVisiblePeerAgents(selected, agents, resolver)).toEqual([agents[1], agents[2]]);
    resolver.mockResolvedValue({ exists: false, agentIds: [] });
    expect(await filterVisiblePeerAgents(selected, agents, resolver)).toEqual([agents[1]]);
  });

  it("hides failing or malformed group results while keeping explicit immutable IDs visible", async () => {
    const visibility = { mode: "selected" as const, agentIds: ["agent-a"], groups: ["team"] };
    const failing = vi.fn(async () => { throw new Error("private backend diagnostic"); });
    expect(await filterVisiblePeerAgents(visibility, agents, failing)).toEqual([agents[0]]);
    const corrupt = vi.fn(async () => ({ exists: true, agentIds: [123] as unknown as string[] }));
    expect(await filterVisiblePeerAgents(visibility, agents, corrupt)).toEqual([agents[0]]);
    await expect(resolveVisibilitySelection("team", agents, failing)).rejects.toMatchObject({ code: "invalid_visibility", status: 400 });
  });

  it.each(["", " ", ",;|", "alice,", ",alice", "alice,,bravo", "alice ; | bravo", "unknown", "ALICE", "alice@remote", "agent-a@remote", "bad\u0000token", "x".repeat(129), "界".repeat(43)])(
    "refuses malformed, unknown, remote-qualified or oversized selection %j with a closed actionable error", async raw => {
      const resolver = absent();
      const error: unknown = await resolveVisibilitySelection(raw, agents, resolver).catch((value: unknown) => value);
      expect(error).toBeInstanceOf(InvalidVisibility);
      expect(error).toMatchObject({ code: "invalid_visibility", status: 400 });
      expect(String(error)).toContain("exact local agent IDs/names and existing Nexus groups");
      expect((error as Error).cause).toBeUndefined();
    },
  );

  it("enforces 512 input tokens, 16KiB total bytes and 32 distinct groups before querying", async () => {
    const resolver = absent();
    expect((await resolveVisibilitySelection(Array(512).fill("alice").join(" "), agents, resolver)).agentIds).toEqual(["agent-a"]);
    for (const raw of [Array(513).fill("alice").join(" "), " ".repeat(16_384) + "alice", Array.from({ length: 33 }, (_, i) => `group-${i}`).join(",")]) {
      await expect(resolveVisibilitySelection(raw, agents, resolver)).rejects.toBeInstanceOf(InvalidVisibility);
    }
    expect(resolver).not.toHaveBeenCalled();
    const manyAgents = Array.from({ length: 512 }, (_, i) => agent(`immutable-${i}`, `n${i}`));
    const selected = await resolveVisibilitySelection(manyAgents.map(a => a.name).join(" "), manyAgents, resolver);
    expect(selected.agentIds).toHaveLength(512);
    expect(resolver).not.toHaveBeenCalled();
  });

  it.each(["selection", "export"])("caps group query concurrency at four across 32 distinct groups during %s", async phase => {
    const gates = Array.from({ length: 8 }, deferred);
    const names = Array.from({ length: 32 }, (_, index) => `group-${index}`);
    let active = 0;
    let peak = 0;
    let started = 0;
    const resolver = vi.fn(async (_name: string) => {
      const batch = Math.floor(started++ / 4);
      active += 1;
      peak = Math.max(peak, active);
      await gates[batch]!.promise;
      active -= 1;
      return { exists: true, agentIds: ["agent-a"] };
    });
    const pending = phase === "selection" ? resolveVisibilitySelection(names.join(","), agents, resolver)
      : filterVisiblePeerAgents({ mode: "selected", agentIds: [], groups: names }, agents, resolver);
    for (let batch = 0; batch < 8; batch += 1) {
      await microtasks();
      expect(resolver).toHaveBeenCalledTimes((batch + 1) * 4);
      expect(active).toBe(4);
      gates[batch]!.resolve();
    }
    await pending;
    expect(peak).toBe(4);
    expect(active).toBe(0);
  });

  it("deduplicates group queries and hides over-cap stored groups while retaining explicit IDs", async () => {
    const resolver = vi.fn(async () => ({ exists: true, agentIds: ["opaque-id-b"] }));
    const selected = await resolveVisibilitySelection("team,team,team", agents, resolver);
    expect(selected.groups).toEqual(["team"]);
    expect(resolver).toHaveBeenCalledTimes(1);
    resolver.mockClear();
    expect(await filterVisiblePeerAgents({ mode: "selected", agentIds: ["agent-a"], groups: Array(40).fill("team") }, agents, resolver)).toEqual([agents[0], agents[1]]);
    expect(resolver).toHaveBeenCalledTimes(1);
    resolver.mockClear();
    expect(await filterVisiblePeerAgents({ mode: "selected", agentIds: ["agent-a"], groups: Array.from({ length: 33 }, (_, i) => `g${i}`) }, agents, resolver)).toEqual([agents[0]]);
    expect(resolver).not.toHaveBeenCalled();
  });

  it("queries only the read-only existing Core group method using the exact gateway service envelope and one-second bound", async () => {
    vi.mocked(callDaemonQuery).mockResolvedValueOnce({ exists: true, agentIds: ["opaque-id-b", "agent-a", "agent-a"] });
    expect(await resolvePeerVisibilityGroup("old-team")).toEqual({ exists: true, agentIds: ["agent-a", "opaque-id-b"] });
    expect(callDaemonQuery).toHaveBeenCalledExactlyOnceWith("local.peerVisibility.resolveGroup", { group: "old-team" }, {
      // T-1234: the Gateway's own service principal, not the human local operator.
      name: "Nexus Gateway", project: "default", sessionId: "gateway-service", runtimeId: "gateway-service",
      kind: "app", locality: "local", access: "gateway", principalId: "gateway", tier: "admin",
    }, { timeoutMs: 1000, signal: expect.any(AbortSignal) });
  });

  it("refuses malformed group responses and suppresses daemon diagnostics", async () => {
    for (const result of [null, { exists: "yes", agentIds: [] }, { exists: true, agentIds: ["x".repeat(257)] }, { exists: true, agentIds: Array(513).fill("agent-a") }]) {
      vi.mocked(callDaemonQuery).mockResolvedValueOnce(result);
      await expect(resolvePeerVisibilityGroup("team")).rejects.toMatchObject({ code: "invalid_visibility" });
    }
    vi.mocked(callDaemonQuery).mockRejectedValueOnce(new Error("private daemon diagnostics"));
    await expect(resolvePeerVisibilityGroup("team")).rejects.toThrowError(InvalidVisibility);
    expect(callDaemonQuery).toHaveBeenCalledTimes(5);
    await expect(resolvePeerVisibilityGroup("remote@node")).rejects.toThrowError(InvalidVisibility);
    expect(callDaemonQuery).toHaveBeenCalledTimes(5);
  });
});
